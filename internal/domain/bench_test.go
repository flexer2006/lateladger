package domain

import (
	"fmt"
	"testing"
	"time"
	"uuid"
)

func BenchmarkComputeSnapshotChecksum(b *testing.B) {
	t0 := time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC)
	items := make([]EventDigestItem, 100)
	for i := range items {
		items[i] = EventDigestItem{
			EventTime: t0.Add(time.Duration(i) * time.Second),
			EventID:   "00000000-0000-0000-0000-000000000001",
			Amount:    int64(i * 100),
		}
	}

	b.ReportAllocs()
	for b.Loop() {
		checksum := ComputeSnapshotChecksum(items)
		if len(checksum) != sha256HexLen {
			b.Fatalf("invalid checksum length: %d", len(checksum))
		}
	}
}

func BenchmarkComputeSnapshotChecksum_Empty(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		checksum := ComputeSnapshotChecksum(nil)
		if checksum != emptySHA256Hex {
			b.Fatalf("unexpected empty checksum: %s", checksum)
		}
	}
}

func BenchmarkSnapshot_SHA256Merkle(b *testing.B) {
	const numEvents = 1000
	baseTime := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	items := make([]EventDigestItem, numEvents)

	for i := range numEvents {
		items[i] = EventDigestItem{
			EventID:   fmt.Sprintf("ev-%04d", numEvents-i),
			Amount:    int64(i * 1000),
			EventTime: baseTime.Add(time.Duration(i) * time.Minute),
		}
	}

	b.ReportAllocs()
	for b.Loop() {
		checksum := ComputeSnapshotChecksum(items)
		if len(checksum) != sha256HexLen {
			b.Fatalf("invalid checksum length: %d", len(checksum))
		}
	}
}

func BenchmarkFingerprint_ScopedIdempotencyKey(b *testing.B) {
	tenantID := uuid.New().String()
	idemKey := "idem-synth-bench-001"

	b.ReportAllocs()
	for b.Loop() {
		fp := ScopedFingerprint(tenantID, idemKey)
		if len(fp) != sha256HexLen {
			b.Fatalf("invalid fingerprint length: %d", len(fp))
		}
	}
}

func BenchmarkDeterministicEventUUID(b *testing.B) {
	tenantID := uuid.New().String()
	accountID := "acct-synth-bench-001"
	idemKey := "idem-synth-bench-001"

	b.ReportAllocs()
	for b.Loop() {
		id := DeterministicEventUUID(tenantID, accountID, idemKey)
		if len(id) != uuidTextLen {
			b.Fatalf("invalid uuid length: %d", len(id))
		}
	}
}

func BenchmarkInterval_Contains(b *testing.B) {
	start := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	query := time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)

	iv, err := NewHalfOpenInterval(start, end)
	if err != nil {
		b.Fatalf("failed to create interval: %v", err)
	}

	b.ReportAllocs()
	for b.Loop() {
		if !iv.Contains(query) {
			b.Fatal("query point should be contained")
		}
	}
}

func BenchmarkSafeAdd(b *testing.B) {
	var acc int64 = 1000
	b.ReportAllocs()
	for b.Loop() {
		next, err := SafeAdd(acc, 50)
		if err != nil {
			b.Fatalf("SafeAdd failed: %v", err)
		}
		acc = next
		if acc > 1_000_000_000 {
			acc = 1000
		}
	}
}
