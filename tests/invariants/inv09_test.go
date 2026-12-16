//go:build integration

package invariants

import (
	"fmt"
	"testing"
	"time"
	"uuid"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	inv09QuotaTenMillion  = testutil.MicroUnit(10_000_000)
	inv09W1InitUnits      = int64(50_000)
	inv09LateUnitsSmall   = int64(10_000)
	inv09LateUnitsMedium  = int64(20_000)
	inv09LateUnitsLarge   = int64(75_000)
	inv09MultiW1Units     = int64(100_000)
	inv09MultiLateCount   = 5
	inv09MultiLateUnits   = int64(15_000)
	inv09DedupUnits       = int64(42_000)
	inv09OffsetFifteenMin = 15 * time.Minute
	inv09OffsetTwentyMin  = 20 * time.Minute
	inv09OffsetFortyFive  = 45 * time.Minute
	inv09TwoHours         = 2 * time.Hour
)

func TestInvariant_INV09_LateEventPreservesClosedWindowSnapshot(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv09-01",
		AccountID:  "acct-synth-inv09-01",
		MeterID:    "meter-synth-inv09-01",
		QuotaLimit: inv09QuotaTenMillion,
	})

	w1Start := testutil.SynthEpoch
	w1End := w1Start.Add(time.Hour)
	closedWindowID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-inv09-w1",
		MeterID:    fx.MeterID,
		StartTime:  w1Start,
		EndTime:    w1End,
	})
	activeWindowID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-inv09-w2",
		MeterID:    fx.MeterID,
		StartTime:  w1End,
		EndTime:    w1End.Add(time.Hour),
	})

	evTime := w1Start.Add(inv09OffsetFifteenMin)
	if err := h.Repo.RecordUsageEvent(ctx, nil, new(domain.UsageEvent{
		EventID:        "evt-synth-inv09-w1-init",
		TenantID:       fx.TenantUUID,
		AccountID:      fx.AccountID,
		MeterID:        fx.MeterID,
		Amount:         inv09W1InitUnits,
		IdempotencyKey: "idem-synth-inv09-w1-01",
		EventTime:      evTime,
		ArrivalTime:    evTime,
		TargetWindowID: closedWindowID,
		Status:         domain.UsageEventStatusAccepted,
		CreatedAt:      evTime,
	})); err != nil {
		t.Fatalf("[%s] record initial event failed: %v", testutil.ErrCodeInv09LateEventOverwrite, err)
	}

	snapsBefore, err := h.Repo.CloseWindowSerializable(ctx, fx.TenantUUID, closedWindowID)
	if err != nil || len(snapsBefore) == 0 {
		t.Fatalf("[%s] failed to close window 1: snaps=%d err=%v",
			testutil.ErrCodeInv09LateEventOverwrite, len(snapsBefore), err)
	}
	snap1Before := snapsBefore[0]

	lateEventTime := w1Start.Add(inv09OffsetFortyFive)
	if !testutil.NewWindowInterval(w1Start, w1End).Contains(lateEventTime) {
		t.Fatalf("[%s] test setup error: late event time is not in window 1", testutil.ErrCodeInv09LateEventOverwrite)
	}

	const lateEventID = "evt-synth-inv09-late-01"
	if recErr := h.Repo.RecordUsageEvent(ctx, nil, new(domain.UsageEvent{
		EventID:        lateEventID,
		TenantID:       fx.TenantUUID,
		AccountID:      fx.AccountID,
		MeterID:        fx.MeterID,
		Amount:         inv09LateUnitsMedium,
		IdempotencyKey: "idem-synth-inv09-late-01",
		EventTime:      lateEventTime,
		ArrivalTime:    w1End.Add(inv09OffsetTwentyMin),
		Status:         domain.UsageEventStatusAccepted,
		CreatedAt:      w1End.Add(inv09OffsetTwentyMin),
	})); recErr != nil {
		t.Fatalf("[%s] record late source event failed: %v", testutil.ErrCodeInv09LateEventOverwrite, recErr)
	}

	if adjErr := h.Repo.RecordLateAdjustment(ctx, nil, new(domain.LateAdjustment{
		AdjustmentID:      uuid.NewV7(),
		TenantID:          fx.TenantUUID,
		SourceEventID:     lateEventID,
		ClosedWindowID:    closedWindowID,
		EffectiveWindowID: activeWindowID,
		AccountID:         fx.AccountID,
		MeterID:           fx.MeterID,
		Amount:            inv09LateUnitsMedium,
		Reason:            domain.AdjustmentReasonLateArrival,
		CreatedAt:         w1End.Add(inv09OffsetTwentyMin),
	})); adjErr != nil {
		t.Fatalf("[%s] failed to record late adjustment: %v", testutil.ErrCodeInv09LateEventOverwrite, adjErr)
	}

	snap1After, err := testutil.GetWindowSnapshotSummary(ctx, h.Repo, fx.TenantUUID, closedWindowID)
	if err != nil {
		t.Fatalf("[%s] snapshot missing for closed window: %v", testutil.ErrCodeInv09LateEventOverwrite, err)
	}
	if snap1After.TotalAmount != snap1Before.TotalAmount {
		t.Fatalf("[%s] CRITICAL: Closed window total units altered from %d to %d after late event!",
			testutil.ErrCodeInv09LateEventOverwrite, snap1Before.TotalAmount, snap1After.TotalAmount)
	}
	if snap1After.PayloadChecksum != snap1Before.PayloadChecksum {
		t.Fatalf("[%s] CRITICAL: Closed window Merkle hash changed from %s to %s!",
			testutil.ErrCodeInv09LateEventOverwrite, snap1Before.PayloadChecksum, snap1After.PayloadChecksum)
	}
}

func TestInvariant_INV09_LateEventAppendedToLateAdjustments(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv09-02",
		AccountID:  "acct-synth-inv09-02",
		MeterID:    "meter-synth-inv09-02",
		QuotaLimit: inv09QuotaTenMillion,
	})

	startTime := testutil.SynthEpoch
	closedWindowID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-inv09-closed-02",
		MeterID:    fx.MeterID,
		StartTime:  startTime,
		EndTime:    startTime.Add(time.Hour),
	})
	activeWindowID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-inv09-active-02",
		MeterID:    fx.MeterID,
		StartTime:  startTime.Add(time.Hour),
		EndTime:    startTime.Add(inv09TwoHours),
	})

	if _, err := h.Repo.CloseWindowSerializable(ctx, fx.TenantUUID, closedWindowID); err != nil {
		t.Fatalf("[%s] close window failed: %v", testutil.ErrCodeInv09LateEventOverwrite, err)
	}

	const lateEvID = "evt-synth-inv09-late-02"
	if err := h.Repo.RecordUsageEvent(ctx, nil, new(domain.UsageEvent{
		EventID:        lateEvID,
		TenantID:       fx.TenantUUID,
		AccountID:      fx.AccountID,
		MeterID:        fx.MeterID,
		Amount:         inv09LateUnitsLarge,
		IdempotencyKey: "idem-synth-inv09-late-02",
		EventTime:      startTime.Add(inv09OffsetTwentyMin),
		ArrivalTime:    startTime.Add(inv09TwoHours),
		Status:         domain.UsageEventStatusAccepted,
		CreatedAt:      startTime.Add(inv09TwoHours),
	})); err != nil {
		t.Fatalf("[%s] record late source event failed: %v", testutil.ErrCodeInv09LateEventOverwrite, err)
	}

	if err := h.Repo.RecordLateAdjustment(ctx, nil, new(domain.LateAdjustment{
		AdjustmentID:      uuid.NewV7(),
		TenantID:          fx.TenantUUID,
		SourceEventID:     lateEvID,
		ClosedWindowID:    closedWindowID,
		EffectiveWindowID: activeWindowID,
		AccountID:         fx.AccountID,
		MeterID:           fx.MeterID,
		Amount:            inv09LateUnitsLarge,
		Reason:            domain.AdjustmentReasonLateArrival,
		CreatedAt:         startTime.Add(inv09TwoHours),
	})); err != nil {
		t.Fatalf("[%s] recording late adjustment failed: %v", testutil.ErrCodeInv09LateEventOverwrite, err)
	}

	adjustments, err := testutil.ListLateAdjustmentsByClosedWindow(ctx, h.Repo, fx.TenantUUID, closedWindowID)
	if err != nil {
		t.Fatalf("[%s] list adjustments failed: %v", testutil.ErrCodeInv09LateEventOverwrite, err)
	}
	if len(adjustments) != 1 {
		t.Fatalf("[%s] expected 1 adjustment row, found %d", testutil.ErrCodeInv09LateEventOverwrite, len(adjustments))
	}

	rec := adjustments[0]
	if rec.SourceEventID != lateEvID || rec.ClosedWindowID != closedWindowID || rec.EffectiveWindowID != activeWindowID {
		t.Fatalf("[%s] adjustment record metadata mismatch: %+v", testutil.ErrCodeInv09LateEventOverwrite, rec)
	}
	if rec.Amount != inv09LateUnitsLarge {
		t.Fatalf("[%s] adjustment units mismatch: expected %d, got %d",
			testutil.ErrCodeInv09LateEventOverwrite, inv09LateUnitsLarge, rec.Amount)
	}
}

func TestInvariant_INV09_LateAdjustmentsImmutability(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv09-03",
		AccountID:  "acct-synth-inv09-03",
		MeterID:    "meter-synth-inv09-03",
		QuotaLimit: inv09QuotaTenMillion,
	})

	startTime := testutil.SynthEpoch
	closedWindowID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-inv09-closed-03",
		MeterID:    fx.MeterID,
		StartTime:  startTime,
		EndTime:    startTime.Add(time.Hour),
	})
	activeWindowID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-inv09-active-03",
		MeterID:    fx.MeterID,
		StartTime:  startTime.Add(time.Hour),
		EndTime:    startTime.Add(inv09TwoHours),
	})

	if _, err := h.Repo.CloseWindowSerializable(ctx, fx.TenantUUID, closedWindowID); err != nil {
		t.Fatalf("[%s] close window failed: %v", testutil.ErrCodeInv09LateEventOverwrite, err)
	}

	const srcEventID = "evt-synth-inv09-immut-03"
	if err := h.Repo.RecordUsageEvent(ctx, nil, new(domain.UsageEvent{
		EventID:        srcEventID,
		TenantID:       fx.TenantUUID,
		AccountID:      fx.AccountID,
		MeterID:        fx.MeterID,
		Amount:         inv09LateUnitsSmall,
		IdempotencyKey: "idem-synth-inv09-immut-03",
		EventTime:      startTime.Add(inv09OffsetTwentyMin),
		ArrivalTime:    startTime.Add(inv09TwoHours),
		Status:         domain.UsageEventStatusAccepted,
		CreatedAt:      startTime.Add(inv09TwoHours),
	})); err != nil {
		t.Fatalf("[%s] record source event failed: %v", testutil.ErrCodeInv09LateEventOverwrite, err)
	}

	if err := h.Repo.RecordLateAdjustment(ctx, nil, new(domain.LateAdjustment{
		AdjustmentID:      uuid.NewV7(),
		TenantID:          fx.TenantUUID,
		SourceEventID:     srcEventID,
		ClosedWindowID:    closedWindowID,
		EffectiveWindowID: activeWindowID,
		AccountID:         fx.AccountID,
		MeterID:           fx.MeterID,
		Amount:            inv09LateUnitsSmall,
		Reason:            domain.AdjustmentReasonLateArrival,
		CreatedAt:         startTime.Add(inv09TwoHours),
	})); err != nil {
		t.Fatalf("[%s] record late adjustment failed: %v", testutil.ErrCodeInv09LateEventOverwrite, err)
	}

	if err := testutil.AssertClosedWindowMutationRejected(
		ctx, h.Repo, fx.TenantUUID,
		testutil.MutateLateAdjustmentsUpdateByWindowSQL,
		testutil.TriggerErrIllegalMutation,
		fx.TenantUUID, closedWindowID,
	); err != nil {
		t.Fatalf("[%s] late_adjustments UPDATE trigger check failed: %v", testutil.ErrCodeInv09LateEventOverwrite, err)
	}

	if err := testutil.AssertClosedWindowMutationRejected(
		ctx, h.Repo, fx.TenantUUID,
		testutil.MutateLateAdjustmentsDeleteByWindowSQL,
		testutil.TriggerErrIllegalMutation,
		fx.TenantUUID, closedWindowID,
	); err != nil {
		t.Fatalf("[%s] late_adjustments DELETE trigger check failed: %v", testutil.ErrCodeInv09LateEventOverwrite, err)
	}
}

func TestInvariant_INV09_MultipleLateEventsCumulativeRouting(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv09-04",
		AccountID:  "acct-synth-inv09-04",
		MeterID:    "meter-synth-inv09-04",
		QuotaLimit: inv09QuotaTenMillion,
	})

	startTime := testutil.SynthEpoch
	closedWindowID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-inv09-multi-w1",
		MeterID:    fx.MeterID,
		StartTime:  startTime,
		EndTime:    startTime.Add(time.Hour),
	})
	activeWindowID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-inv09-multi-w2",
		MeterID:    fx.MeterID,
		StartTime:  startTime.Add(time.Hour),
		EndTime:    startTime.Add(inv09TwoHours),
	})

	evTime := startTime.Add(inv09OffsetTwentyMin)
	if err := h.Repo.RecordUsageEvent(ctx, nil, new(domain.UsageEvent{
		EventID:        "evt-synth-inv09-multi-init",
		TenantID:       fx.TenantUUID,
		AccountID:      fx.AccountID,
		MeterID:        fx.MeterID,
		Amount:         inv09MultiW1Units,
		IdempotencyKey: "idem-synth-inv09-multi-init",
		EventTime:      evTime,
		ArrivalTime:    evTime,
		TargetWindowID: closedWindowID,
		Status:         domain.UsageEventStatusAccepted,
		CreatedAt:      evTime,
	})); err != nil {
		t.Fatalf("[%s] record initial event failed: %v", testutil.ErrCodeInv09LateEventOverwrite, err)
	}

	snapsBefore, err := h.Repo.CloseWindowSerializable(ctx, fx.TenantUUID, closedWindowID)
	if err != nil || len(snapsBefore) == 0 {
		t.Fatalf("[%s] close window failed: snaps=%d err=%v", testutil.ErrCodeInv09LateEventOverwrite, len(snapsBefore), err)
	}
	snapBefore := snapsBefore[0]

	expectedTotalAdjustments := int64(inv09MultiLateCount) * inv09MultiLateUnits
	for i := range inv09MultiLateCount {
		evID := fmt.Sprintf("evt-synth-inv09-late-%02d", i)
		createdAt := startTime.Add(inv09TwoHours + time.Duration(i)*time.Second)
		if recErr := h.Repo.RecordUsageEvent(ctx, nil, new(domain.UsageEvent{
			EventID:        evID,
			TenantID:       fx.TenantUUID,
			AccountID:      fx.AccountID,
			MeterID:        fx.MeterID,
			Amount:         inv09MultiLateUnits,
			IdempotencyKey: fmt.Sprintf("idem-synth-inv09-late-%02d", i),
			EventTime:      startTime.Add(inv09OffsetFortyFive),
			ArrivalTime:    createdAt,
			Status:         domain.UsageEventStatusAccepted,
			CreatedAt:      createdAt,
		})); recErr != nil {
			t.Fatalf("[%s] failed recording late source event %d: %v", testutil.ErrCodeInv09LateEventOverwrite, i, recErr)
		}

		if adjErr := h.Repo.RecordLateAdjustment(ctx, nil, new(domain.LateAdjustment{
			AdjustmentID:      uuid.NewV7(),
			TenantID:          fx.TenantUUID,
			SourceEventID:     evID,
			ClosedWindowID:    closedWindowID,
			EffectiveWindowID: activeWindowID,
			AccountID:         fx.AccountID,
			MeterID:           fx.MeterID,
			Amount:            inv09MultiLateUnits,
			Reason:            domain.AdjustmentReasonLateArrival,
			CreatedAt:         createdAt,
		})); adjErr != nil {
			t.Fatalf("[%s] failed recording late adjustment %d: %v", testutil.ErrCodeInv09LateEventOverwrite, i, adjErr)
		}
	}

	adjustments, err := testutil.ListLateAdjustmentsByClosedWindow(ctx, h.Repo, fx.TenantUUID, closedWindowID)
	if err != nil {
		t.Fatalf("[%s] list adjustments failed: %v", testutil.ErrCodeInv09LateEventOverwrite, err)
	}
	if len(adjustments) != inv09MultiLateCount {
		t.Fatalf("[%s] expected %d adjustments, got %d",
			testutil.ErrCodeInv09LateEventOverwrite, inv09MultiLateCount, len(adjustments))
	}

	var sumAdjustments int64
	for _, a := range adjustments {
		var addErr error
		sumAdjustments, addErr = domain.SafeAdd(sumAdjustments, a.Amount)
		if addErr != nil {
			t.Fatalf("[%s] overflow: %v", testutil.ErrCodeInv09LateEventOverwrite, addErr)
		}
	}
	if sumAdjustments != expectedTotalAdjustments {
		t.Fatalf("[%s] sum of adjustments mismatch: expected %d, got %d",
			testutil.ErrCodeInv09LateEventOverwrite, expectedTotalAdjustments, sumAdjustments)
	}

	snapAfter, err := testutil.GetWindowSnapshotSummary(ctx, h.Repo, fx.TenantUUID, closedWindowID)
	if err != nil {
		t.Fatalf("[%s] failed querying snapshot: %v", testutil.ErrCodeInv09LateEventOverwrite, err)
	}
	if snapAfter.TotalAmount != snapBefore.TotalAmount || snapAfter.PayloadChecksum != snapBefore.PayloadChecksum {
		t.Fatalf("[%s] closed window snapshot was corrupted by late event stream!",
			testutil.ErrCodeInv09LateEventOverwrite)
	}
}

func TestInvariant_INV09_LateAdjustmentDeduplication(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv09-05",
		AccountID:  "acct-synth-inv09-05",
		MeterID:    "meter-synth-inv09-05",
		QuotaLimit: inv09QuotaTenMillion,
	})

	w1Start := testutil.SynthEpoch
	w1End := w1Start.Add(time.Hour)
	closedWindowID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-inv09-dedup-c1",
		MeterID:    fx.MeterID,
		StartTime:  w1Start,
		EndTime:    w1End,
	})
	activeWindowID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-inv09-dedup-a1",
		MeterID:    fx.MeterID,
		StartTime:  w1End,
		EndTime:    w1End.Add(time.Hour),
	})

	const sourceEventID = "evt-synth-inv09-source-dup"
	evTime := w1Start.Add(inv09OffsetFifteenMin)
	if err := h.Repo.RecordUsageEvent(ctx, nil, new(domain.UsageEvent{
		EventID:        sourceEventID,
		TenantID:       fx.TenantUUID,
		AccountID:      fx.AccountID,
		MeterID:        fx.MeterID,
		Amount:         inv09DedupUnits,
		IdempotencyKey: "idem-synth-inv09-source-dup",
		EventTime:      evTime,
		ArrivalTime:    evTime,
		TargetWindowID: closedWindowID,
		Status:         domain.UsageEventStatusAccepted,
		CreatedAt:      evTime,
	})); err != nil {
		t.Fatalf("record source event failed: %v", err)
	}

	if _, err := h.Repo.CloseWindowSerializable(ctx, fx.TenantUUID, closedWindowID); err != nil {
		t.Fatalf("failed closing window 1: %v", err)
	}

	if recErr := h.Repo.RecordLateAdjustment(ctx, nil, new(domain.LateAdjustment{
		AdjustmentID:      uuid.NewV7(),
		TenantID:          fx.TenantUUID,
		SourceEventID:     sourceEventID,
		ClosedWindowID:    closedWindowID,
		EffectiveWindowID: activeWindowID,
		AccountID:         fx.AccountID,
		MeterID:           fx.MeterID,
		Amount:            inv09DedupUnits,
		Reason:            domain.AdjustmentReasonLateArrival,
		CreatedAt:         w1End,
	})); recErr != nil {
		t.Fatalf("first late adjustment insert failed: %v", recErr)
	}

	if recErr := h.Repo.RecordLateAdjustment(ctx, nil, new(domain.LateAdjustment{
		AdjustmentID:      uuid.NewV7(),
		TenantID:          fx.TenantUUID,
		SourceEventID:     sourceEventID,
		ClosedWindowID:    closedWindowID,
		EffectiveWindowID: activeWindowID,
		AccountID:         fx.AccountID,
		MeterID:           fx.MeterID,
		Amount:            inv09DedupUnits,
		Reason:            domain.AdjustmentReasonLateArrival,
		CreatedAt:         w1End.Add(time.Second),
	})); recErr != nil {
		t.Fatalf("second duplicate late adjustment insert should be idempotent, failed with: %v", recErr)
	}

	count, err := testutil.CountLateAdjustmentsByClosedWindow(ctx, h.Repo, fx.TenantUUID, closedWindowID)
	if err != nil {
		t.Fatalf("failed querying late_adjustments table: %v", err)
	}
	if count != 1 {
		t.Fatalf("[SC-07 VIOLATION] expected exactly 1 late adjustment row, got %d (duplicate row inserted!)", count)
	}
}
