package domain

import (
	"encoding/hex"
	"testing"
	"time"
	"uuid"
)

func FuzzMerkleChecksum(f *testing.F) {
	f.Add("ev-001", int64(100), int64(1700000000), "ev-002", int64(200), int64(1700000100), "ev-003", int64(300), int64(1700000200))
	f.Add("ev-003", int64(300), int64(1700000200), "ev-002", int64(200), int64(1700000100), "ev-001", int64(100), int64(1700000000))
	f.Add("ev-beta", int64(50), int64(1700000000), "ev-alpha", int64(50), int64(1700000000), "ev-gamma", int64(50), int64(1700000000))
	f.Add("ev-same", int64(500), int64(1700000000), "ev-same", int64(100), int64(1700000000), "ev-same", int64(250), int64(1700000000))
	f.Add("ev-dup", int64(100), int64(1700000000), "ev-dup", int64(100), int64(1700000000), "ev-other", int64(200), int64(1700000500))
	f.Add("ev-max-lua", int64(9007199254740991), int64(1700000000), "ev-min", int64(1), int64(1700000050), "ev-zero", int64(0), int64(1700000100))
	f.Add("ev:colon,comma", int64(150), int64(1700000000), "ev::double", int64(250), int64(1700000100), "ev,,comma", int64(350), int64(1700000200))
	f.Add("", int64(10), int64(1700000000), "ev-utf8-\u00e9-01", int64(20), int64(1700000100), "ev-sym-\u2605-01", int64(30), int64(1700000200))

	f.Fuzz(func(t *testing.T, id1 string, amt1, t1Sec int64, id2 string, amt2, t2Sec int64, id3 string, amt3, t3Sec int64) {
		t1 := time.Unix(t1Sec, 0).UTC()
		t2 := time.Unix(t2Sec, 0).UTC()
		t3 := time.Unix(t3Sec, 0).UTC()

		item1 := EventDigestItem{EventID: id1, Amount: amt1, EventTime: t1}
		item2 := EventDigestItem{EventID: id2, Amount: amt2, EventTime: t2}
		item3 := EventDigestItem{EventID: id3, Amount: amt3, EventTime: t3}

		perm1 := [...]EventDigestItem{item1, item2, item3}
		perm2 := [...]EventDigestItem{item3, item2, item1}
		perm3 := [...]EventDigestItem{item2, item1, item3}
		perm4 := [...]EventDigestItem{item3, item1, item2}

		hash1 := ComputeSnapshotChecksum(perm1[:])
		hash2 := ComputeSnapshotChecksum(perm2[:])
		hash3 := ComputeSnapshotChecksum(perm3[:])
		hash4 := ComputeSnapshotChecksum(perm4[:])

		if hash1 != hash2 || hash1 != hash3 || hash1 != hash4 {
			t.Fatalf("checksum not permutation-invariant across orders:\n  h1=%s\n  h2=%s\n  h3=%s\n  h4=%s",
				hash1, hash2, hash3, hash4)
		}

		if len(hash1) != sha256HexLen {
			t.Fatalf("expected %d-char hex digest, got %d chars: %s", sha256HexLen, len(hash1), hash1)
		}

		if _, decErr := hex.DecodeString(hash1); decErr != nil {
			t.Fatalf("output is not valid hex: %s (err: %v)", hash1, decErr)
		}

		hash1Repeat := ComputeSnapshotChecksum(perm1[:])
		if hash1 != hash1Repeat {
			t.Fatalf("non-deterministic checksum: first=%s, second=%s", hash1, hash1Repeat)
		}

		permDup := [...]EventDigestItem{item1, item1, item2, item2, item3}
		hashDup := ComputeSnapshotChecksum(permDup[:])
		if len(hashDup) != sha256HexLen {
			t.Fatalf("duplicate event checksum length invalid: %d", len(hashDup))
		}

		emptyHashNil := ComputeSnapshotChecksum(nil)
		emptyHashSlice := ComputeSnapshotChecksum([]EventDigestItem{})
		if emptyHashNil != emptySHA256Hex {
			t.Fatalf("nil slice checksum mismatch: got %s, expected %s", emptyHashNil, emptySHA256Hex)
		}
		if emptyHashSlice != emptySHA256Hex {
			t.Fatalf("empty slice checksum mismatch: got %s, expected %s", emptyHashSlice, emptySHA256Hex)
		}
	})
}

func FuzzWindowInterval(f *testing.F) {
	f.Add(int64(1700000000), int64(1700003600), int64(1700001800), int32(900))

	tLeap2024Start := time.Date(2024, time.February, 29, 0, 0, 0, 0, time.UTC).Unix()
	tLeap2024End := time.Date(2024, time.March, 1, 0, 0, 0, 0, time.UTC).Unix()
	f.Add(tLeap2024Start, tLeap2024End, tLeap2024Start+43200, int32(900))

	tNonLeapStart := time.Date(2025, time.February, 28, 0, 0, 0, 0, time.UTC).Unix()
	tNonLeapEnd := time.Date(2025, time.March, 1, 0, 0, 0, 0, time.UTC).Unix()
	f.Add(tNonLeapStart, tNonLeapEnd, tNonLeapStart+3600, int32(1800))

	tYearEndStart := time.Date(2026, time.December, 31, 23, 0, 0, 0, time.UTC).Unix()
	tYearEndEnd := time.Date(2027, time.January, 1, 1, 0, 0, 0, time.UTC).Unix()
	f.Add(tYearEndStart, tYearEndEnd, tYearEndStart+3600, int32(300))

	f.Add(int64(1700003600), int64(1700000000), int64(1700001800), int32(900))
	f.Add(int64(1700000000), int64(1700000000), int64(1700000000), int32(0))
	f.Add(int64(1700000000), int64(1700003600), int64(1700000000), int32(900))
	f.Add(int64(1700000000), int64(1700003600), int64(1700003600), int32(900))
	f.Add(int64(1700000000), int64(1700007200), int64(1700003600), int32(0))

	tLeap2028Start := time.Date(2028, time.February, 29, 0, 0, 0, 0, time.UTC).Unix()
	tLeap2028End := time.Date(2028, time.March, 1, 0, 0, 0, 0, time.UTC).Unix()
	f.Add(tLeap2028Start, tLeap2028End, tLeap2028Start, int32(600))

	f.Fuzz(func(t *testing.T, startSec, endSec, querySec int64, graceSec int32) {
		start := time.Unix(startSec, 0).UTC()
		end := time.Unix(endSec, 0).UTC()
		query := time.Unix(querySec, 0).UTC()
		grace := time.Duration(graceSec) * time.Second

		iv, err := NewHalfOpenInterval(start, end)
		if !end.After(start) {
			if err == nil {
				t.Fatalf("expected ErrInvalidInterval when end <= start: start=%v, end=%v", start, end)
			}
			return
		}
		if err != nil {
			t.Fatalf("unexpected error creating interval [%v, %v): %v", start, end, err)
		}

		contained := iv.Contains(query)
		expected := (!query.Before(start)) && query.Before(end)
		if contained != expected {
			t.Fatalf("half-open invariant mismatch: Contains(%v)=%v, expected=%v for interval [%v, %v)",
				query, contained, expected, start, end)
		}

		if !iv.Contains(start) {
			t.Fatalf("lower boundary Start=%v must be contained in [%v, %v)", start, start, end)
		}
		if iv.Contains(end) {
			t.Fatalf("upper boundary End=%v must NOT be contained in [%v, %v)", end, start, end)
		}
		if iv.Contains(start.Add(-time.Nanosecond)) {
			t.Fatalf("point just before Start must NOT be contained in [%v, %v)", start, end)
		}
		if iv.End.Sub(iv.Start) > time.Nanosecond {
			if !iv.Contains(end.Add(-time.Nanosecond)) {
				t.Fatalf("point just before End must be contained in [%v, %v)", start, end)
			}
		}

		dur := iv.End.Sub(iv.Start)
		if dur <= 0 {
			t.Fatalf("interval duration must be positive, got %v", dur)
		}

		wm := iv.Watermark(grace)
		expectedWm := end.Add(grace).UTC()
		if !wm.Equal(expectedWm) {
			t.Fatalf("watermark mismatch: got %v, expected %v", wm, expectedWm)
		}
		if grace >= 0 && wm.Before(end) {
			t.Fatalf("watermark with non-negative grace must not precede end: wm=%v, end=%v", wm, end)
		}

		if graceSec >= 0 && graceSec <= 86400 {
			w := new(BillingWindow{
				WindowID:           "win-fuzz-001",
				MeterID:            "meter-fuzz",
				Status:             WindowStateOpen,
				StartTime:          iv.Start,
				EndTime:            iv.End,
				WatermarkTime:      wm,
				TenantID:           uuid.New(),
				GracePeriodSeconds: graceSec,
			})

			if vErr := w.Validate(); vErr != nil {
				t.Fatalf("valid window failed validation: %v", vErr)
			}

			if !w.CanTransitionTo(WindowStatePendingClose) {
				t.Fatalf("window in OPEN must be able to transition to PENDING_CLOSE")
			}
			if tErr := w.TransitionTo(WindowStatePendingClose); tErr != nil {
				t.Fatalf("transition to PENDING_CLOSE failed: %v", tErr)
			}
			if w.Status != WindowStatePendingClose {
				t.Fatalf("expected status PENDING_CLOSE, got %s", w.Status)
			}

			if !w.CanTransitionTo(WindowStateClosed) {
				t.Fatalf("window in PENDING_CLOSE must be able to transition to CLOSED")
			}
			if tErr := w.TransitionTo(WindowStateClosed); tErr != nil {
				t.Fatalf("transition to CLOSED failed: %v", tErr)
			}
			if w.Status != WindowStateClosed {
				t.Fatalf("expected status CLOSED, got %s", w.Status)
			}
			if w.ClosedAt == nil {
				t.Fatalf("expected ClosedAt timestamp to be populated upon entering CLOSED state")
			}

			if !w.CanTransitionTo(WindowStateArchived) {
				t.Fatalf("window in CLOSED must be able to transition to ARCHIVED")
			}
			if tErr := w.TransitionTo(WindowStateArchived); tErr != nil {
				t.Fatalf("transition to ARCHIVED failed: %v", tErr)
			}
			if w.Status != WindowStateArchived {
				t.Fatalf("expected status ARCHIVED, got %s", w.Status)
			}

			if w.CanTransitionTo(WindowStateOpen) {
				t.Fatalf("ARCHIVED window must not transition to OPEN")
			}
			if w.CanTransitionTo(WindowStateClosed) {
				t.Fatalf("ARCHIVED window must not transition to CLOSED")
			}
			if tErr := w.TransitionTo(WindowStateOpen); tErr == nil {
				t.Fatalf("expected error transitioning from ARCHIVED to OPEN")
			}
		}
	})
}
