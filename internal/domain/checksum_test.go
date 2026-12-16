package domain

import (
	"errors"
	"strings"
	"testing"
	"time"
	"uuid"
)

func TestComputeSnapshotChecksum_DeterministicVectors(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC)
	t1 := time.Date(2026, 11, 10, 0, 1, 0, 0, time.UTC)
	t5 := time.Date(2026, 11, 10, 0, 5, 0, 0, time.UTC)

	tests := [...]struct {
		name, want string
		items      []EventDigestItem
	}{
		{
			name:  "empty_slice",
			items: nil,
			want:  "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		},
		{
			name: "single_item",
			items: []EventDigestItem{
				{EventID: "00000000-0000-0000-0000-000000000001", Amount: 100, EventTime: t0},
			},
			want: "33ff5c37cbe063da79313ddc9eabac8cd82c267912c2d11160734cef9df5bf84",
		},
		{
			name: "two_items_unsorted",
			items: []EventDigestItem{
				{EventID: "00000000-0000-0000-0000-000000000002", Amount: 250, EventTime: t5},
				{EventID: "00000000-0000-0000-0000-000000000001", Amount: 100, EventTime: t0},
			},
			want: "9234e2c1e1507aa676064f16b8aedd7b78b8da17e93a96cf35bb5d05a27a0a34",
		},
		{
			name: "three_items_tiebreak_by_event_id",
			items: []EventDigestItem{
				{EventID: "00000000-0000-0000-0000-00000000000b", Amount: 50, EventTime: t0},
				{EventID: "00000000-0000-0000-0000-00000000000a", Amount: 30, EventTime: t0},
				{EventID: "00000000-0000-0000-0000-00000000000c", Amount: 100, EventTime: t1},
			},
			want: "fd36970dbfd6049dcca202a800afc37cf6217ee3ccf0267997d6445300494b21",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := ComputeSnapshotChecksum(tc.items); got != tc.want {
				t.Fatalf("ComputeSnapshotChecksum() = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestValidateIdempotencyKey(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		expectedErr error
		name, key   string
	}{
		{expectedErr: nil, name: "Valid normal key", key: "idem-req-12345"},
		{expectedErr: nil, name: "Valid 1-char key", key: "a"},
		{expectedErr: nil, name: "Valid 128-char key", key: strings.Repeat("x", 128)},
		{expectedErr: ErrEmptyIdempotencyKey, name: "Empty key rejected", key: ""},
		{expectedErr: ErrEmptyIdempotencyKey, name: "Whitespace spaces key rejected", key: "   "},
		{expectedErr: ErrEmptyIdempotencyKey, name: "Whitespace tab key rejected", key: "\t"},
		{expectedErr: ErrEmptyIdempotencyKey, name: "Whitespace newline key rejected", key: "\n"},
		{expectedErr: ErrInvalidIdentifier, name: "Colon rejected", key: "idem:123"},
		{expectedErr: ErrInvalidIdentifier, name: "Braces rejected", key: "idem{123}"},
		{expectedErr: ErrInvalidIdentifier, name: "Null byte rejected", key: "idem\x00123"},
		{expectedErr: ErrInvalidIdentifier, name: "Internal space rejected", key: "idem 123"},
		{expectedErr: ErrIdempotencyKeyTooLong, name: "129-char key rejected", key: strings.Repeat("x", 129)},
		{expectedErr: ErrIdempotencyKeyTooLong, name: "Long key rejected", key: strings.Repeat("x", 256)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := ValidateIdempotencyKey(tt.key)
			if !errors.Is(err, tt.expectedErr) {
				t.Fatalf("expected err %v, got %v", tt.expectedErr, err)
			}
		})
	}
}

func TestIdempotencyKey_Vectors(t *testing.T) {
	t.Parallel()

	const (
		key      = "idem-req-12345"
		tenantID = "tenant-xyz"
	)

	tests := [...]struct {
		check func(t *testing.T)
		name  string
	}{
		{
			name: "idempotency_key_sha256",
			check: func(t *testing.T) {
				want := "b9f657d02a066cb1acf55c02c8bbe28a3406c44a91fd02cc8b1454d461d34616"
				if got := IdempotencyKey(key); got != want {
					t.Fatalf("IdempotencyKey mismatch: want %s, got %s", want, got)
				}
			},
		},
		{
			name: "scoped_fingerprint_sha256",
			check: func(t *testing.T) {
				wantScoped := "39c03ef55080301e3a557c7d21683a4215fc025462e64f13ef9b27d1bf65a1fd"
				if got := ScopedFingerprint(tenantID, key); got != wantScoped {
					t.Fatalf("ScopedFingerprint mismatch: want %s, got %s", wantScoped, got)
				}
			},
		},
		{
			name: "scoped_account_fingerprint_delimiter_separation",
			check: func(t *testing.T) {
				fpA := ScopedAccountFingerprint(tenantID, "acc:1", "k2")
				fpB := ScopedAccountFingerprint(tenantID, "acc", "1:k2")
				if len(fpA) != 64 || fpA == fpB {
					t.Fatalf("ScopedAccountFingerprint delimiter collision or invalid length: %s vs %s", fpA, fpB)
				}
			},
		},
		{
			name: "deterministic_event_uuid_invariants",
			check: func(t *testing.T) {
				evUUID1 := DeterministicEventUUID(tenantID, "acc:1", "k2")
				evUUID2 := DeterministicEventUUID(tenantID, "acc:1", "k2")
				evUUID3 := DeterministicEventUUID(tenantID, "acc", "1:k2")
				if evUUID1 != evUUID2 || evUUID1 == evUUID3 || len(evUUID1) != 36 {
					t.Fatalf("DeterministicEventUUID failed invariants: %s / %s / %s", evUUID1, evUUID2, evUUID3)
				}
			},
		},
		{
			name: "derive_deterministic_uuid_v4",
			check: func(t *testing.T) {
				u1 := DeriveDeterministicUUIDv4("seed-synth-a")
				u2 := DeriveDeterministicUUIDv4("seed-synth-a")
				u3 := DeriveDeterministicUUIDv4("seed-synth-b")
				if u1 != u2 || u1 == u3 || u1 == uuid.Nil() {
					t.Fatalf("DeriveDeterministicUUIDv4 failed invariants: %v / %v / %v", u1, u2, u3)
				}
				if u1[uuidVersionByteIdx]&0xf0 != uuidVersion4Bits {
					t.Fatalf("expected version 4 nibble, got %x", u1[uuidVersionByteIdx])
				}
				if u1[uuidVariantByteIdx]&0xc0 != uuidVariantRFC4122Bits {
					t.Fatalf("expected RFC4122 variant bits, got %x", u1[uuidVariantByteIdx])
				}
			},
		},
		{
			name: "request_fingerprint_canonical_and_collision_safe",
			check: func(t *testing.T) {
				fp1 := RequestFingerprint("acct:1", "m2", 500)
				fp2 := RequestFingerprint("acct:1", "m2", 500)
				fp3 := RequestFingerprint("acct", "1:m2", 500)
				fp4 := RequestFingerprint("acct:1", "m2", 501)
				if len(fp1) != 64 || fp1 != fp2 || fp1 == fp3 || fp1 == fp4 {
					t.Fatalf("RequestFingerprint failed invariants: %s / %s / %s / %s", fp1, fp2, fp3, fp4)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.check(t)
		})
	}
}

func TestValidateIdentifier(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		wantErr   error
		name, val string
	}{
		{name: "valid_alnum_punct", val: "acct_01.meter-prod", wantErr: nil},
		{name: "valid_64_chars", val: strings.Repeat("a", 64), wantErr: nil},
		{name: "empty_rejected", val: "", wantErr: ErrInvalidIdentifier},
		{name: "65_chars_rejected", val: strings.Repeat("a", 65), wantErr: ErrInvalidIdentifier},
		{name: "whitespace_rejected", val: "acct 01", wantErr: ErrInvalidIdentifier},
		{name: "colon_rejected", val: "acct:01", wantErr: ErrInvalidIdentifier},
		{name: "braces_rejected", val: "{acct}", wantErr: ErrInvalidIdentifier},
		{name: "null_byte_rejected", val: "acct\x001", wantErr: ErrInvalidIdentifier},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := ValidateIdentifier(tc.val); !errors.Is(err, tc.wantErr) {
				t.Fatalf("ValidateIdentifier(%q) = %v, want %v", tc.val, err, tc.wantErr)
			}
		})
	}
}
