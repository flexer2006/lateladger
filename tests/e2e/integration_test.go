//go:build integration

package e2e

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/internal/domain"
	grpcservice "github.com/flexer2006/lateledger/internal/grpc"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	e2eMeterID                = "meter-synth-e2e-001"
	e2eQuotaLimit             = testutil.MicroUnit(50_000_000)
	e2eDeadlineQuotaLimit     = testutil.MicroUnit(10_000_000)
	e2eUnaryUnits             = testutil.MicroUnit(1_000_000)
	e2eStreamUnits            = testutil.MicroUnit(2_000_000)
	e2eLateUnits              = testutil.MicroUnit(500_000)
	e2eDeadlineUnits          = testutil.MicroUnit(1_000)
	e2eStreamCount            = 10
	e2eUnaryTimeout           = 2 * time.Second
	e2eStreamTimeout          = 5 * time.Second
	e2eExpiredDeadlineDelta   = -10 * time.Millisecond
	e2eValidDeadlineDelta     = 2 * time.Second
	e2eSHA256HexLen           = 64
	e2eWindowTwoHoursAgo      = 2 * time.Hour
	e2eWindowOneHour          = time.Hour
	e2eUnaryEventOffset       = 10 * time.Minute
	e2eStreamBaseMinuteOffset = 15
	e2eLateEventOffset        = 45 * time.Minute
	e2eReplayBaseHourOffset   = 12 * time.Hour
	e2eReplayUnitsA           = testutil.MicroUnit(100)
	e2eReplayUnitsB           = testutil.MicroUnit(200)
	e2eReplayUnitsC           = testutil.MicroUnit(300)
	e2eReplayTamperedUnits    = testutil.MicroUnit(301)
	e2eEventuallyTimeout      = 10 * time.Second
	e2eEventuallyPoll         = 15 * time.Millisecond
	e2eCBFailureThreshold     = 3
	e2eCBResetTimeout         = time.Second
	e2eAdmissionTimeout       = 500 * time.Millisecond
)

func startE2EIngestServer(t *testing.T, h *testutil.TestHarness, prefix string) (string, *testutil.GRPCServerHandle) {
	t.Helper()

	topic, producer := testutil.NewLiveProducer(t, prefix)
	cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
		FailureThreshold: e2eCBFailureThreshold,
		ResetTimeout:     e2eCBResetTimeout,
	})
	admEngine := admission.NewEngine(h.RedisClient, h.Repo, cb, admission.EngineConfig{
		Timeout: e2eAdmissionTimeout,
	})
	handler := grpcservice.NewIngestHandler(admEngine, producer, h.Repo, testutil.NewIdempotencyAdapter(admEngine), zap.NewNop())
	return topic, testutil.StartGRPCServer(t, handler)
}

func TestE2E_FullLifecycleIntegration(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-e2e-001",
		AccountID:  "acct-synth-e2e-001",
		MeterID:    e2eMeterID,
		QuotaLimit: e2eQuotaLimit,
	})

	acc, found, accErr := h.Store.GetAccount(ctx, fx.TenantID, fx.AccountID)
	if accErr != nil || !found {
		t.Fatalf("[Stage 1] Failed to seed account %s: %v", fx.AccountID, accErr)
	}
	if acc.QuotaLimit != fx.QuotaLimit {
		t.Fatalf("[Stage 1] Expected quota limit %d, got %d", fx.QuotaLimit, acc.QuotaLimit)
	}
	if acc.AdmissionEpoch != 1 {
		t.Fatalf("[Stage 1] Expected initial admission epoch 1, got %d", acc.AdmissionEpoch)
	}

	now := time.Now().UTC()
	t0 := now.Add(-e2eWindowTwoHoursAgo).Truncate(time.Second)
	t1 := t0.Add(e2eWindowOneHour)
	t2 := t1.Add(e2eWindowOneHour)

	window1ID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-e2e-001",
		MeterID:    fx.MeterID,
		StartTime:  t0,
		EndTime:    t1,
	})

	topic, srv := startE2EIngestServer(t, h, "e2e-lifecycle")
	group := testutil.NextSyntheticID("grp-synth-e2e-lifecycle")
	testutil.StartLiveConsumer(ctx, t, h.Repo, topic, group, kafka.ConsumerConfig{})

	unaryDeadlineCtx, cancelUnary := context.WithTimeout(ctx, e2eUnaryTimeout)
	defer cancelUnary()
	unaryCtx := metadata.AppendToOutgoingContext(unaryDeadlineCtx, testutil.TraceParentHeader, testutil.GenerateTraceParent())

	unaryResp, err := srv.Client.IngestUsage(unaryCtx, new(ingestv1.IngestUsageRequest{
		TenantId:       fx.TenantUUID.String(),
		AccountId:      fx.AccountID,
		MeterId:        fx.MeterID,
		IdempotencyKey: "idem-synth-e2e-unary-001",
		DeltaMicro:     int64(e2eUnaryUnits),
		EventTime:      timestamppb.New(t0.Add(e2eUnaryEventOffset)),
	}))
	if err != nil {
		t.Fatalf("[Stage 2] Unary Ingestion failed: %v", err)
	}
	if !unaryResp.GetAdmitted() || unaryResp.GetStatus() != ingestv1.IngestStatus_INGEST_STATUS_ADMITTED {
		t.Fatalf("[Stage 2] Unary request was not admitted: %+v", unaryResp)
	}

	streamingDeadlineCtx, cancelStreaming := context.WithTimeout(ctx, e2eStreamTimeout)
	defer cancelStreaming()
	streamCtx := metadata.AppendToOutgoingContext(streamingDeadlineCtx, testutil.TraceParentHeader, testutil.GenerateTraceParent())

	stream, err := srv.Client.IngestStream(streamCtx)
	if err != nil {
		t.Fatalf("[Stage 2] Open IngestStream failed: %v", err)
	}
	for i := range e2eStreamCount {
		if sErr := stream.Send(new(ingestv1.IngestStreamRequest{
			TenantId:       fx.TenantUUID.String(),
			AccountId:      fx.AccountID,
			MeterId:        fx.MeterID,
			IdempotencyKey: fmt.Sprintf("idem-synth-e2e-stream-%03d", i),
			DeltaMicro:     int64(e2eStreamUnits),
			EventTime:      timestamppb.New(t0.Add(time.Duration(e2eStreamBaseMinuteOffset+i) * time.Minute)),
		})); sErr != nil {
			t.Fatalf("[Stage 2] Streaming item %d Send failed: %v", i, sErr)
		}
	}
	summaryResp, err := stream.CloseAndRecv()
	if err != nil {
		t.Fatalf("[Stage 2] IngestStream CloseAndRecv failed: %v", err)
	}
	if summaryResp.GetAdmittedCount() != e2eStreamCount || summaryResp.GetRejectedCount() != 0 {
		t.Fatalf("[Stage 2] Unexpected stream summary: %+v", summaryResp)
	}

	expectedCount := 1 + e2eStreamCount
	expectedConsumed := e2eUnaryUnits + testutil.MicroUnit(e2eStreamCount)*e2eStreamUnits

	testutil.Eventually(t, e2eEventuallyTimeout, e2eEventuallyPoll, func() bool {
		cnt, cErr := testutil.CountUsageEventsByTenant(ctx, h.Repo, fx.TenantUUID)
		if cErr != nil || cnt < expectedCount {
			return false
		}
		sum, sErr := h.Store.GetTotalConsumedUnits(ctx, fx.TenantID, fx.AccountID)
		return sErr == nil && sum == expectedConsumed
	})

	dbOffset, err := testutil.GetInboxOffsetByGroup(ctx, h.DBPool, group, topic, 0)
	if err != nil {
		t.Fatalf("[Stage 6] GetInboxOffsetByGroup failed: %v", err)
	}
	if dbOffset < int64(expectedCount-1) {
		t.Fatalf("[Stage 6] Expected inbox offset >= %d, got %d", expectedCount-1, dbOffset)
	}

	snapshots, err := h.Repo.CloseWindowSerializable(ctx, fx.TenantUUID, window1ID)
	if err != nil {
		t.Fatalf("[Stage 7] Window closure failed: %v", err)
	}
	if len(snapshots) == 0 {
		t.Fatalf("[Stage 7] Expected at least 1 window snapshot, got 0")
	}
	snapshot := snapshots[0]

	if snapshot.TotalAmount != int64(expectedConsumed) {
		t.Fatalf("[Stage 7] Sealed snapshot units mismatch: expected %d, got %d",
			expectedConsumed, snapshot.TotalAmount)
	}
	if snapshot.EventCount != int64(expectedCount) {
		t.Fatalf("[Stage 7] Sealed snapshot event count mismatch: expected %d, got %d",
			expectedCount, snapshot.EventCount)
	}
	if len(snapshot.PayloadChecksum) != e2eSHA256HexLen {
		t.Fatalf("[Stage 7] Merkle SHA-256 hash length invalid: got %d characters (%s)",
			len(snapshot.PayloadChecksum), snapshot.PayloadChecksum)
	}

	sealedHash := snapshot.PayloadChecksum
	sealedTotal := snapshot.TotalAmount

	dbWin, err := h.Repo.GetBillingWindow(ctx, fx.TenantUUID, window1ID)
	if err != nil {
		t.Fatalf("[Stage 7] Failed to query billing window from PostgreSQL: %v", err)
	}
	if dbWin.Status != domain.WindowStateClosed {
		t.Fatalf("[Stage 7] Expected window status CLOSED in PostgreSQL, got %s", dbWin.Status)
	}

	window2ID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-e2e-002",
		MeterID:    fx.MeterID,
		StartTime:  t1,
		EndTime:    t2,
	})

	lateCtx := metadata.AppendToOutgoingContext(ctx, testutil.TraceParentHeader, testutil.GenerateTraceParent())
	lateResp, err := srv.Client.IngestUsage(lateCtx, new(ingestv1.IngestUsageRequest{
		TenantId:       fx.TenantUUID.String(),
		AccountId:      fx.AccountID,
		MeterId:        fx.MeterID,
		IdempotencyKey: "idem-synth-e2e-late-001",
		DeltaMicro:     int64(e2eLateUnits),
		EventTime:      timestamppb.New(t0.Add(e2eLateEventOffset)),
	}))
	if err != nil || !lateResp.GetAdmitted() {
		t.Fatalf("[Stage 8] Late IngestUsage failed: %v", err)
	}

	var adjCount int
	testutil.Eventually(t, e2eEventuallyTimeout, e2eEventuallyPoll, func() bool {
		adjCount, _ = testutil.CountLateAdjustmentsByTenant(ctx, h.Repo, fx.TenantUUID)
		return adjCount >= 1
	})
	if adjCount != 1 {
		t.Fatalf("[Stage 8] Expected 1 late_adjustments row, got %d", adjCount)
	}

	adjDetail, err := testutil.GetLateAdjustmentDetails(ctx, h.Repo, fx.TenantUUID)
	if err != nil {
		t.Fatalf("[Stage 8] Failed reading late_adjustments: %v", err)
	}
	if adjDetail.ClosedWindowID != window1ID || adjDetail.EffectiveWindowID != window2ID || adjDetail.Amount != int64(e2eLateUnits) {
		t.Fatalf("[Stage 8] Unexpected late_adjustments detail: %+v", adjDetail)
	}

	summary, err := testutil.GetWindowSnapshotSummary(ctx, h.Repo, fx.TenantUUID, window1ID)
	if err != nil {
		t.Fatalf("[Stage 8] Failed to read snapshot from PostgreSQL: %v", err)
	}
	if summary.PayloadChecksum != sealedHash {
		t.Fatalf("[Stage 8] Closed window snapshot hash mutated: was %s, now %s",
			sealedHash, summary.PayloadChecksum)
	}
	if summary.TotalAmount != sealedTotal {
		t.Fatalf("[Stage 8] Closed window snapshot units mutated: was %d, now %d",
			sealedTotal, summary.TotalAmount)
	}

	testutil.AssertImmutabilityTriggers(ctx, t, h.Repo, fx.TenantUUID, window1ID, sealedTotal, true)
}

func TestE2E_StreamingIngestClientDeadline(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-deadline",
		AccountID:  "acct-synth-deadline",
		MeterID:    "meter-synth-stream",
		QuotaLimit: e2eDeadlineQuotaLimit,
	})
	_, srv := startE2EIngestServer(t, h, "e2e-deadline")

	cases := [...]struct {
		name, idemKey string
		delta         time.Duration
		wantErr       bool
	}{
		{
			name:    "expired_deadline_rejected",
			idemKey: "idem-synth-deadline-expired",
			delta:   e2eExpiredDeadlineDelta,
			wantErr: true,
		},
		{
			name:    "valid_deadline_admitted",
			idemKey: "idem-synth-deadline-valid",
			delta:   e2eValidDeadlineDelta,
			wantErr: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reqCtx, cancel := context.WithDeadline(ctx, time.Now().Add(tc.delta))
			defer cancel()

			stream, openErr := srv.Client.IngestStream(reqCtx)
			if tc.wantErr {
				if openErr == nil {
					_ = stream.Send(new(ingestv1.IngestStreamRequest{
						TenantId:       fx.TenantUUID.String(),
						AccountId:      fx.AccountID,
						MeterId:        fx.MeterID,
						IdempotencyKey: tc.idemKey,
						DeltaMicro:     int64(e2eDeadlineUnits),
						EventTime:      timestamppb.Now(),
					}))
					_, openErr = stream.CloseAndRecv()
				}
				if openErr == nil || status.Code(openErr) != codes.DeadlineExceeded {
					t.Fatalf("expected DeadlineExceeded under expired deadline, got err=%v", openErr)
				}
				return
			}
			if openErr != nil {
				t.Fatalf("expected valid stream open under deadline, got error: %v", openErr)
			}
			if sendErr := stream.Send(new(ingestv1.IngestStreamRequest{
				TenantId:       fx.TenantUUID.String(),
				AccountId:      fx.AccountID,
				MeterId:        fx.MeterID,
				IdempotencyKey: tc.idemKey,
				DeltaMicro:     int64(e2eDeadlineUnits),
				EventTime:      timestamppb.Now(),
			})); sendErr != nil {
				t.Fatalf("stream.Send failed: %v", sendErr)
			}
			summary, recvErr := stream.CloseAndRecv()
			if recvErr != nil || summary.GetAdmittedCount() != 1 {
				t.Fatalf("expected valid stream admission, got summary=%+v err=%v", summary, recvErr)
			}
		})
	}
}

func TestE2E_DeterministicReplayIntegrity(t *testing.T) {
	t.Parallel()

	baseTime := testutil.SynthEpoch.Add(e2eReplayBaseHourOffset)
	events := []testutil.UsageEvent{
		{
			EventID:        "evt-synth-003",
			Units:          e2eReplayUnitsC,
			EventTime:      baseTime.Add(3 * time.Minute),
			IdempotencyKey: "idem-synth-003",
		},
		{
			EventID:        "evt-synth-001",
			Units:          e2eReplayUnitsA,
			EventTime:      baseTime.Add(1 * time.Minute),
			IdempotencyKey: "idem-synth-001",
		},
		{
			EventID:        "evt-synth-002",
			Units:          e2eReplayUnitsB,
			EventTime:      baseTime.Add(2 * time.Minute),
			IdempotencyKey: "idem-synth-002",
		},
	}

	baseline := testutil.CalculateChecksum(events)
	tampered := slices.Clone(events)
	tampered[0].Units = e2eReplayTamperedUnits

	cases := [...]struct {
		name      string
		input     []testutil.UsageEvent
		wantEqual bool
	}{
		{
			name:      "identical_event_slice_produces_identical_checksum",
			input:     events,
			wantEqual: true,
		},
		{
			name:      "reordered_event_slice_produces_identical_checksum",
			input:     []testutil.UsageEvent{events[1], events[2], events[0]},
			wantEqual: true,
		},
		{
			name:      "tampered_event_amount_produces_different_checksum",
			input:     tampered,
			wantEqual: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := testutil.CalculateChecksum(tc.input)
			if tc.wantEqual && got != baseline {
				t.Fatalf("checksum mismatch: %s != %s", got, baseline)
			}
			if !tc.wantEqual && got == baseline {
				t.Fatalf("tampered event produced identical checksum: %s", baseline)
			}
		})
	}
}
