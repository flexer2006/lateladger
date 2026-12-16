//go:build integration

package invariants

import (
	"fmt"
	"testing"
	"time"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	inv08QuotaTenMillion      = testutil.MicroUnit(10_000_000)
	inv08SealEventCount       = 10
	inv08SealUnitsPerEvent    = testutil.MicroUnit(15_000)
	inv08SealMinuteStep       = 5
	inv08UpdateEventUnits     = int64(50_000)
	inv08DeleteEventUnits     = int64(20_000)
	inv08InsertEventUnits     = int64(25_000)
	inv08SnapshotEventUnits   = int64(30_000)
	inv08SnapshotTamperAmount = int64(999_999)
	inv08ChecksumUnitsA       = testutil.MicroUnit(100_000)
	inv08ChecksumUnitsB       = testutil.MicroUnit(200_000)
	inv08ChecksumUnitsC       = testutil.MicroUnit(300_000)
	inv08EventOffsetTenMin    = 10 * time.Minute
	inv08EventOffsetFifteen   = 15 * time.Minute
	inv08EventOffsetTwenty    = 20 * time.Minute
	inv08ChecksumBaseHour     = 10 * time.Hour
	inv08ChecksumOffsetMid    = 15 * time.Minute
	inv08ChecksumOffsetLate   = 30 * time.Minute
)

func TestInvariant_INV08_WindowCloseSnapshotSealing(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv08-01",
		AccountID:  "acct-synth-inv08-01",
		MeterID:    "meter-synth-inv08-01",
		QuotaLimit: inv08QuotaTenMillion,
	})

	expectedTotalUnits := testutil.MicroUnit(inv08SealEventCount) * inv08SealUnitsPerEvent
	p, _, _ := startProdPipelineWithConsumer(ctx, t, h, "inv08-seal")

	windowBase := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	windowEnd := windowBase.Add(time.Hour)
	liveWindowID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-inv08-live-01",
		MeterID:    fx.MeterID,
		StartTime:  windowBase,
		EndTime:    windowEnd,
	})

	for i := range inv08SealEventCount {
		evTime := windowBase.Add(time.Duration(i*inv08SealMinuteStep) * time.Minute)
		idemKey := fmt.Sprintf("idem-synth-inv08-ev-%02d", i)
		resp, reqErr := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, idemKey, int64(inv08SealUnitsPerEvent), evTime))
		if reqErr != nil || !resp.GetAdmitted() {
			t.Fatalf("[%s] ingest event %d failed: %v", testutil.ErrCodeInv08MutateClosedWindow, i, reqErr)
		}
	}

	waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv08MutateClosedWindow, inv08SealEventCount, expectedTotalUnits)

	ingestedEvents, err := h.Store.GetEventsForAccount(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetEventsForAccount failed: %v", testutil.ErrCodeInv08MutateClosedWindow, err)
	}
	if len(ingestedEvents) != inv08SealEventCount {
		t.Fatalf("[%s] expected %d events in DB, got %d", testutil.ErrCodeInv08MutateClosedWindow, inv08SealEventCount, len(ingestedEvents))
	}

	snapshots, err := h.Repo.CloseWindowSerializable(ctx, fx.TenantUUID, liveWindowID)
	if err != nil {
		t.Fatalf("[%s] window closure failed: %v", testutil.ErrCodeInv08MutateClosedWindow, err)
	}
	if len(snapshots) != 1 {
		t.Fatalf("[%s] expected 1 window snapshot, got %d", testutil.ErrCodeInv08MutateClosedWindow, len(snapshots))
	}
	snapshot := snapshots[0]

	w, err := h.Repo.GetBillingWindow(ctx, fx.TenantUUID, liveWindowID)
	if err != nil || w.Status != domain.WindowStateClosed {
		t.Fatalf("[%s] expected window status %s, got %+v err=%v",
			testutil.ErrCodeInv08MutateClosedWindow, domain.WindowStateClosed, w, err)
	}
	if snapshot.EventCount != inv08SealEventCount {
		t.Fatalf("[%s] snapshot event count mismatch: expected %d, got %d",
			testutil.ErrCodeInv08MutateClosedWindow, inv08SealEventCount, snapshot.EventCount)
	}
	if snapshot.TotalAmount != int64(expectedTotalUnits) {
		t.Fatalf("[%s] snapshot total units mismatch: expected %d, got %d",
			testutil.ErrCodeInv08MutateClosedWindow, expectedTotalUnits, snapshot.TotalAmount)
	}

	expectedChecksum := testutil.CalculateChecksum(ingestedEvents)
	if snapshot.PayloadChecksum != expectedChecksum {
		t.Fatalf("[%s] snapshot payload checksum mismatch: expected %s, got %s",
			testutil.ErrCodeInv08MutateClosedWindow, expectedChecksum, snapshot.PayloadChecksum)
	}
}

func seedInv08Window(
	t *testing.T,
	h *testutil.TestHarness,
	suffix string,
) (testutil.SeedFixture, string) {
	t.Helper()

	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv08-" + suffix,
		AccountID:  "acct-synth-inv08-" + suffix,
		MeterID:    "meter-synth-inv08-" + suffix,
		QuotaLimit: inv08QuotaTenMillion,
	})
	startTime := testutil.SynthEpoch
	windowID := testutil.CreateBillingWindow(t.Context(), t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-inv08-" + suffix,
		MeterID:    fx.MeterID,
		StartTime:  startTime,
		EndTime:    startTime.Add(time.Hour),
	})
	return fx, windowID
}

func recordInv08UsageEvent(
	t *testing.T,
	h *testutil.TestHarness,
	fx testutil.SeedFixture,
	windowID string,
	eventID string,
	idemKey string,
	offset time.Duration,
	amount int64,
) {
	t.Helper()

	evTime := testutil.SynthEpoch.Add(offset)
	if err := h.Repo.RecordUsageEvent(t.Context(), nil, new(domain.UsageEvent{
		EventID:        eventID,
		TenantID:       fx.TenantUUID,
		AccountID:      fx.AccountID,
		MeterID:        fx.MeterID,
		Amount:         amount,
		IdempotencyKey: idemKey,
		EventTime:      evTime,
		ArrivalTime:    evTime,
		TargetWindowID: windowID,
		Status:         domain.UsageEventStatusAccepted,
		CreatedAt:      evTime,
	})); err != nil {
		t.Fatalf("[%s] record usage event failed: %v", testutil.ErrCodeInv08MutateClosedWindow, err)
	}
}

func TestInvariant_INV08_DirectUpdateOnClosedWindowUsageEventsBlocked(t *testing.T) {
	h := testutil.NewTestHarness(t)
	fx, windowID := seedInv08Window(t, h, "02")
	recordInv08UsageEvent(t, h, fx, windowID, "evt-synth-inv08-update-target", "idem-synth-inv08-update-target", inv08EventOffsetTenMin, inv08UpdateEventUnits)
	closeWindowAndAssertMutationRejected(
		t.Context(), t, h, fx.TenantUUID, windowID,
		testutil.ErrCodeInv08MutateClosedWindow,
		testutil.MutateUsageEventsUpdateByWindowSQL,
		testutil.TriggerErrIllegalMutation,
		fx.TenantUUID, windowID,
	)
}

func TestInvariant_INV08_DirectDeleteOnClosedWindowUsageEventsBlocked(t *testing.T) {
	h := testutil.NewTestHarness(t)
	fx, windowID := seedInv08Window(t, h, "03")
	recordInv08UsageEvent(t, h, fx, windowID, "evt-synth-inv08-delete-target", "idem-synth-inv08-delete-target", inv08EventOffsetFifteen, inv08DeleteEventUnits)
	closeWindowAndAssertMutationRejected(
		t.Context(), t, h, fx.TenantUUID, windowID,
		testutil.ErrCodeInv08MutateClosedWindow,
		testutil.MutateUsageEventsDeleteByWindowSQL,
		testutil.TriggerErrIllegalMutation,
		fx.TenantUUID, windowID,
	)
}

func TestInvariant_INV08_DirectInsertOnClosedWindowUsageEventsBlocked(t *testing.T) {
	h := testutil.NewTestHarness(t)
	fx, windowID := seedInv08Window(t, h, "04")
	closeWindowAndAssertMutationRejected(
		t.Context(), t, h, fx.TenantUUID, windowID,
		testutil.ErrCodeInv08MutateClosedWindow,
		testutil.InsertUsageEventDirectSQL,
		testutil.TriggerErrIllegalMutation,
		fx.TenantUUID, "evt-synth-inv08-insert-target", fx.AccountID, fx.MeterID,
		inv08InsertEventUnits, "idem-synth-inv08-insert-target",
		testutil.SynthEpoch.Add(inv08EventOffsetTwenty), windowID,
	)
}

func TestInvariant_INV08_DirectUpdateOrDeleteOnSnapshotBlocked(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()
	fx, windowID := seedInv08Window(t, h, "05")
	recordInv08UsageEvent(t, h, fx, windowID, "evt-synth-inv08-snap-ev", "idem-synth-inv08-snap-01", inv08EventOffsetTwenty, inv08SnapshotEventUnits)

	snapshots, err := h.Repo.CloseWindowSerializable(ctx, fx.TenantUUID, windowID)
	if err != nil || len(snapshots) == 0 {
		t.Fatalf("[%s] window close failed: snaps=%d err=%v", testutil.ErrCodeInv08MutateClosedWindow, len(snapshots), err)
	}
	originalSnapshot := snapshots[0]

	if updErr := testutil.AssertClosedWindowMutationRejected(
		ctx, h.Repo, fx.TenantUUID,
		testutil.MutateWindowSnapshotsUpdateSQL,
		testutil.TriggerErrIllegalSnapshotMutation,
		inv08SnapshotTamperAmount, fx.TenantUUID, windowID,
	); updErr != nil {
		t.Fatalf("[%s] snapshot UPDATE check failed: %v", testutil.ErrCodeInv08MutateClosedWindow, updErr)
	}

	if delErr := testutil.AssertClosedWindowMutationRejected(
		ctx, h.Repo, fx.TenantUUID,
		testutil.MutateWindowSnapshotsDeleteSQL,
		testutil.TriggerErrIllegalSnapshotMutation,
		fx.TenantUUID, windowID,
	); delErr != nil {
		t.Fatalf("[%s] snapshot DELETE check failed: %v", testutil.ErrCodeInv08MutateClosedWindow, delErr)
	}

	snapAfter, err := testutil.GetWindowSnapshotSummary(ctx, h.Repo, fx.TenantUUID, windowID)
	if err != nil {
		t.Fatalf("[%s] failed reading snapshot post-attack: %v", testutil.ErrCodeInv08MutateClosedWindow, err)
	}
	if snapAfter.TotalAmount != originalSnapshot.TotalAmount || snapAfter.PayloadChecksum != originalSnapshot.PayloadChecksum {
		t.Fatalf("[%s] snapshot data was altered after rejected mutations", testutil.ErrCodeInv08MutateClosedWindow)
	}
}

func TestInvariant_INV08_ReopeningClosedWindowForbidden(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()
	fx, windowID := seedInv08Window(t, h, "06")

	if _, err := h.Repo.CloseWindowSerializable(ctx, fx.TenantUUID, windowID); err != nil {
		t.Fatalf("[%s] close window failed: %v", testutil.ErrCodeInv08MutateClosedWindow, err)
	}

	for _, targetState := range [...]domain.WindowState{domain.WindowStateOpen, domain.WindowStatePendingClose} {
		if err := testutil.AssertClosedWindowMutationRejected(
			ctx, h.Repo, fx.TenantUUID,
			testutil.MutateBillingWindowsReopenSQL,
			testutil.TriggerErrIllegalStateTransition,
			string(targetState), fx.TenantUUID, windowID,
		); err != nil {
			t.Fatalf("[%s] transition CLOSED -> %s check failed: %v",
				testutil.ErrCodeInv08MutateClosedWindow, targetState, err)
		}
	}
}

func TestInvariant_INV08_ChecksumBitForBitAuditMatch(t *testing.T) {
	t.Parallel()

	baseTime := testutil.SynthEpoch.Add(inv08ChecksumBaseHour)
	events := []testutil.UsageEvent{
		{
			EventID:        "evt-synth-inv08-01",
			Units:          inv08ChecksumUnitsA,
			EventTime:      baseTime,
			IdempotencyKey: "idem-synth-inv08-k01",
		},
		{
			EventID:        "evt-synth-inv08-02",
			Units:          inv08ChecksumUnitsB,
			EventTime:      baseTime.Add(inv08ChecksumOffsetMid),
			IdempotencyKey: "idem-synth-inv08-k02",
		},
		{
			EventID:        "evt-synth-inv08-03",
			Units:          inv08ChecksumUnitsC,
			EventTime:      baseTime.Add(inv08ChecksumOffsetLate),
			IdempotencyKey: "idem-synth-inv08-k03",
		},
	}

	baseline := testutil.CalculateChecksum(events)
	cases := [...]struct {
		name  string
		input []testutil.UsageEvent
	}{
		{
			name:  "deterministic_repeat_calculation",
			input: events,
		},
		{
			name:  "order_invariant_permutation",
			input: []testutil.UsageEvent{events[2], events[1], events[0]},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := testutil.CalculateChecksum(tc.input)
			if got != baseline {
				t.Fatalf("[%s] checksum mismatch: expected %s, got %s",
					testutil.ErrCodeInv08MutateClosedWindow, baseline, got)
			}
		})
	}
}
