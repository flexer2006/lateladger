//go:build integration

package e2e

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/internal/closer"
	"github.com/flexer2006/lateledger/internal/domain"
	grpcservice "github.com/flexer2006/lateledger/internal/grpc"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/internal/server"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	livePipeMeterID            = "meter-synth-live-001"
	livePipeQuotaLimit         = testutil.MicroUnit(50_000_000)
	liveDegradedQuotaLimit     = testutil.MicroUnit(10_000)
	liveUnaryUnits             = int64(5_000_000)
	liveStreamItemCount        = 5
	liveStreamUnitsPerItem     = int64(3_000_000)
	liveLateEventUnits         = int64(1_000_000)
	liveRaceUnits              = int64(2_500_000)
	liveDegradedDelta          = int64(1_500)
	liveHotDelta               = int64(1_000)
	liveExpectedCombinedTotal  = liveDegradedDelta + liveHotDelta
	liveConsumerBatchSizeLarge = 500
	liveAdmissionTimeout       = 100 * time.Millisecond
	liveCBResetTimeout         = 100 * time.Millisecond
	liveCloserPollInterval     = 100 * time.Millisecond
	liveCloserMaxRetries       = 5
	liveCloserInitBackoff      = 20 * time.Millisecond
	liveCloserMaxBackoff       = 100 * time.Millisecond
	liveEventuallyTimeout      = 10 * time.Second
	liveEventuallyPoll         = 10 * time.Millisecond
	liveWindowTwoHoursAgo      = 2 * time.Hour
	liveWindowTwoHourSpan      = 2 * time.Hour
	liveWindowOneHourSpan      = time.Hour
	liveUnaryOffset            = 10 * time.Minute
	liveStreamBaseMinute       = 15
	liveStreamStepMinute       = 5
	liveLateOffset             = 45 * time.Minute
	liveRaceEventOffset        = 30 * time.Minute
	liveMigrationURLEnv        = "LATELEDGER_DATABASE_MIGRATION_URL"
	liveCLIMigrateSubcmd       = "migrate"
	livePartitionZero          = int32(0)
	livePrivCasesPerTable      = 2
)

var errSimulatedKafkaOutage = errors.New("simulated transient kafka broker outage")

type failingThenWorkingProducer struct {
	inner     grpcservice.UsageEventProducer
	failFirst atomic.Bool
}

var _ grpcservice.UsageEventProducer = (*failingThenWorkingProducer)(nil)

func (f *failingThenWorkingProducer) ProduceUsageEvent(ctx context.Context, event *domain.UsageEvent) error {
	if f.failFirst.CompareAndSwap(true, false) {
		return errSimulatedKafkaOutage
	}
	return f.inner.ProduceUsageEvent(ctx, event)
}

func TestLiveE2E_FullPipeline(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-live-pipeline",
		AccountID:  "acct-synth-live-001",
		MeterID:    livePipeMeterID,
		QuotaLimit: livePipeQuotaLimit,
	})

	acc, found, accErr := h.Store.GetAccount(ctx, fx.TenantID, fx.AccountID)
	if accErr != nil || !found {
		t.Fatalf("[Stage 1] Failed to seed account %s: %v", fx.AccountID, accErr)
	}
	if acc.QuotaLimit != fx.QuotaLimit {
		t.Fatalf("[Stage 1] Expected quota limit %d, got %d", fx.QuotaLimit, acc.QuotaLimit)
	}
	if acc.AdmissionEpoch != 1 {
		t.Fatalf("[Stage 1] Expected initial epoch 1, got %d", acc.AdmissionEpoch)
	}

	now := time.Now().UTC()
	t0 := now.Add(-liveWindowTwoHoursAgo).Truncate(time.Second)
	t1 := t0.Add(liveWindowOneHourSpan)
	t2 := t1.Add(liveWindowTwoHourSpan)
	watermarkT1 := t1.Add(testutil.DefaultGracePeriod)

	window1ID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID:    fx.TenantUUID,
		WindowID:      "win-synth-live-01",
		MeterID:       fx.MeterID,
		StartTime:     t0,
		EndTime:       t1,
		WatermarkTime: watermarkT1,
	})

	topic, producer := testutil.NewLiveProducer(t, "topic-synth-live-pipe")
	consumerGroup := testutil.NextSyntheticID("grp-synth-live-pipe")

	admCB := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
		FailureThreshold: benchCBFailureThreshold,
		ResetTimeout:     liveCBResetTimeout,
	})
	admEngine := admission.NewEngine(h.RedisClient, h.Repo, admCB, admission.EngineConfig{
		Timeout: liveAdmissionTimeout,
	})
	ingestHandler := grpcservice.NewIngestHandler(admEngine, producer, h.Repo, testutil.NewIdempotencyAdapter(admEngine), zap.NewNop())
	srv := testutil.StartGRPCServer(t, ingestHandler)
	if srv.Server.Addr() == "" {
		t.Fatal("[Stage 2] gRPC server address is empty")
	}

	testutil.StartLiveConsumer(ctx, t, h.Repo, topic, consumerGroup, kafka.ConsumerConfig{
		BatchSize: liveConsumerBatchSizeLarge,
	})

	unaryCtx := metadata.AppendToOutgoingContext(ctx, testutil.TraceParentHeader, testutil.GenerateTraceParent())
	unaryResp, err := srv.Client.IngestUsage(unaryCtx, new(ingestv1.IngestUsageRequest{
		TenantId:       fx.TenantUUID.String(),
		AccountId:      fx.AccountID,
		MeterId:        fx.MeterID,
		IdempotencyKey: "idem-synth-live-unary-001",
		DeltaMicro:     liveUnaryUnits,
		EventTime:      timestamppb.New(t0.Add(liveUnaryOffset)),
	}))
	if err != nil {
		t.Fatalf("[Stage 3] IngestUsage unary RPC failed: %v", err)
	}
	if !unaryResp.GetAdmitted() || unaryResp.GetStatus() != ingestv1.IngestStatus_INGEST_STATUS_ADMITTED {
		t.Fatalf("[Stage 3] IngestUsage was not admitted: %+v", unaryResp)
	}
	if unaryResp.GetTransactionId() == "" {
		t.Fatal("[Stage 3] IngestUsage returned empty TransactionId")
	}
	if unaryResp.GetCurrentEpoch() != 1 {
		t.Fatalf("[Stage 3] Expected epoch 1, got %d", unaryResp.GetCurrentEpoch())
	}
	expectedRemainingAfterUnary := int64(fx.QuotaLimit) - liveUnaryUnits
	if unaryResp.GetRemainingQuota() != expectedRemainingAfterUnary {
		t.Fatalf("[Stage 3] Remaining quota mismatch: expected %d, got %d",
			expectedRemainingAfterUnary, unaryResp.GetRemainingQuota())
	}

	streamCtx := metadata.AppendToOutgoingContext(ctx, testutil.TraceParentHeader, testutil.GenerateTraceParent())
	stream, err := srv.Client.IngestStream(streamCtx)
	if err != nil {
		t.Fatalf("[Stage 4] Failed to open IngestStream: %v", err)
	}

	for i := range liveStreamItemCount {
		if sErr := stream.Send(new(ingestv1.IngestStreamRequest{
			TenantId:       fx.TenantUUID.String(),
			AccountId:      fx.AccountID,
			MeterId:        fx.MeterID,
			IdempotencyKey: fmt.Sprintf("idem-synth-live-stream-%03d", i),
			DeltaMicro:     liveStreamUnitsPerItem,
			EventTime:      timestamppb.New(t0.Add(time.Duration(liveStreamBaseMinute+i*liveStreamStepMinute) * time.Minute)),
		})); sErr != nil {
			t.Fatalf("[Stage 4] IngestStream send item %d failed: %v", i, sErr)
		}
	}

	summary, err := stream.CloseAndRecv()
	if err != nil {
		t.Fatalf("[Stage 4] IngestStream CloseAndRecv failed: %v", err)
	}
	if summary.GetTotalReceived() != int64(liveStreamItemCount) {
		t.Fatalf("[Stage 4] TotalReceived mismatch: expected %d, got %d",
			liveStreamItemCount, summary.GetTotalReceived())
	}
	if summary.GetAdmittedCount() != int64(liveStreamItemCount) {
		t.Fatalf("[Stage 4] AdmittedCount mismatch: expected %d, got %d",
			liveStreamItemCount, summary.GetAdmittedCount())
	}
	if summary.GetRejectedCount() != 0 {
		t.Fatalf("[Stage 4] RejectedCount expected 0, got %d", summary.GetRejectedCount())
	}
	if summary.GetBatchId() == "" {
		t.Fatal("[Stage 4] BatchId should not be empty")
	}

	totalExpectedAdmitted := liveUnaryUnits + int64(liveStreamItemCount)*liveStreamUnitsPerItem
	expectedTotalEvents := 1 + liveStreamItemCount

	var committedEventsCount int
	testutil.Eventually(t, liveEventuallyTimeout, liveEventuallyPoll, func() bool {
		committedEventsCount, _ = testutil.CountUsageEventsByTenant(ctx, h.Repo, fx.TenantUUID)
		return committedEventsCount >= expectedTotalEvents
	})
	if committedEventsCount != expectedTotalEvents {
		t.Fatalf("[Stage 5] Consumer did not commit all events in time: expected %d, got %d",
			expectedTotalEvents, committedEventsCount)
	}

	consumedAmount, err := h.Store.GetTotalConsumedUnits(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[Stage 5] Failed reading total consumed units: %v", err)
	}
	if int64(consumedAmount) != totalExpectedAdmitted {
		t.Fatalf("[Stage 5] Consumed amount mismatch in PostgreSQL ledger: expected %d, got %d",
			totalExpectedAdmitted, consumedAmount)
	}

	events, err := h.Store.GetEventsForAccount(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[Stage 5] GetEventsForAccount failed: %v", err)
	}
	assignedToWin1 := 0
	for _, ev := range events {
		if ev.WindowID == window1ID {
			assignedToWin1++
		}
	}
	if assignedToWin1 != expectedTotalEvents {
		t.Fatalf("[Stage 5] Expected %d events automatically assigned to %s, got %d",
			expectedTotalEvents, window1ID, assignedToWin1)
	}

	inboxOffset, err := testutil.GetInboxOffsetByGroup(ctx, h.DBPool, consumerGroup, topic, livePartitionZero)
	if err != nil {
		t.Fatalf("[Stage 5] Failed querying kafka_consumer_inbox: %v", err)
	}
	if inboxOffset < int64(expectedTotalEvents-1) {
		t.Fatalf("[Stage 5] Expected inbox offset >= %d, got %d",
			expectedTotalEvents-1, inboxOffset)
	}

	closerCfg := closer.Config{
		PollInterval:        liveCloserPollInterval,
		GracePeriod:         testutil.DefaultGracePeriod,
		BatchSize:           closer.DefaultBatchSize,
		MaxRetries:          liveCloserMaxRetries,
		InitialRetryBackoff: liveCloserInitBackoff,
		MaxRetryBackoff:     liveCloserMaxBackoff,
	}
	closerDaemon, err := closer.NewDaemon(closerCfg, h.Repo, closer.ZeroLagChecker{}, zap.NewNop())
	if err != nil {
		t.Fatalf("[Stage 6] Failed to initialize Daemon: %v", err)
	}

	snapshots, err := closerDaemon.EvaluateAndCloseWindows(ctx, watermarkT1.Add(time.Minute))
	if err != nil {
		t.Fatalf("[Stage 6] EvaluateAndCloseWindows failed: %v", err)
	}
	if len(snapshots) == 0 {
		t.Fatal("[Stage 6] Expected at least 1 closed window snapshot, got 0")
	}

	var sealedSnapshot *domain.WindowSnapshot
	for _, snap := range snapshots {
		if snap.WindowID == window1ID {
			sealedSnapshot = snap
			break
		}
	}
	if sealedSnapshot == nil {
		t.Fatalf("[Stage 6] Snapshot for %s was not found in closer output", window1ID)
	}
	if sealedSnapshot.TotalAmount != totalExpectedAdmitted {
		t.Fatalf("[Stage 6] Snapshot total units mismatch: expected %d, got %d",
			totalExpectedAdmitted, sealedSnapshot.TotalAmount)
	}
	if sealedSnapshot.EventCount != int64(expectedTotalEvents) {
		t.Fatalf("[Stage 6] Snapshot event count mismatch: expected %d, got %d",
			expectedTotalEvents, sealedSnapshot.EventCount)
	}
	if len(sealedSnapshot.PayloadChecksum) != e2eSHA256HexLen {
		t.Fatalf("[Stage 6] Snapshot SHA-256 Merkle hash length invalid: got %d chars (%s)",
			len(sealedSnapshot.PayloadChecksum), sealedSnapshot.PayloadChecksum)
	}

	sealedHash := sealedSnapshot.PayloadChecksum
	sealedTotal := sealedSnapshot.TotalAmount

	dbWin, err := h.Repo.GetBillingWindow(ctx, fx.TenantUUID, window1ID)
	if err != nil {
		t.Fatalf("[Stage 6] Failed querying billing window: %v", err)
	}
	if dbWin.Status != domain.WindowStateClosed {
		t.Fatalf("[Stage 6] Window status expected CLOSED, got %s", dbWin.Status)
	}

	window2ID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-live-02",
		MeterID:    fx.MeterID,
		StartTime:  t1,
		EndTime:    t2,
	})

	lateCtx := metadata.AppendToOutgoingContext(ctx, testutil.TraceParentHeader, testutil.GenerateTraceParent())
	lateResp, err := srv.Client.IngestUsage(lateCtx, new(ingestv1.IngestUsageRequest{
		TenantId:       fx.TenantUUID.String(),
		AccountId:      fx.AccountID,
		MeterId:        fx.MeterID,
		IdempotencyKey: "idem-synth-live-late-001",
		DeltaMicro:     liveLateEventUnits,
		EventTime:      timestamppb.New(t0.Add(liveLateOffset)),
	}))
	if err != nil {
		t.Fatalf("[Stage 7] Late IngestUsage failed: %v", err)
	}
	if !lateResp.GetAdmitted() {
		t.Fatalf("[Stage 7] Late IngestUsage was unexpectedly rejected: %+v", lateResp)
	}

	var adjCount int
	testutil.Eventually(t, liveEventuallyTimeout, liveEventuallyPoll, func() bool {
		committedEventsCount, _ = testutil.CountUsageEventsByTenant(ctx, h.Repo, fx.TenantUUID)
		adjCount, _ = testutil.CountLateAdjustmentsByTenant(ctx, h.Repo, fx.TenantUUID)
		return committedEventsCount >= expectedTotalEvents+1 && adjCount >= 1
	})
	if committedEventsCount != expectedTotalEvents+1 {
		t.Fatalf("[Stage 7] Late event was not committed to PostgreSQL: expected %d, got %d",
			expectedTotalEvents+1, committedEventsCount)
	}
	if adjCount != 1 {
		t.Fatalf("[Stage 7] Expected BatchProcessor to create 1 late_adjustments row, got %d", adjCount)
	}

	lateTargetWin, err := testutil.GetUsageEventTargetWindow(ctx, h.Repo, fx.TenantUUID, lateResp.GetTransactionId())
	if err != nil {
		t.Fatalf("[Stage 7] Failed verifying late usage_event row: %v", err)
	}
	adjDetail, err := testutil.GetLateAdjustmentDetails(ctx, h.Repo, fx.TenantUUID)
	if err != nil {
		t.Fatalf("[Stage 7] Failed verifying late_adjustments row: %v", err)
	}
	if lateTargetWin != nil {
		t.Fatalf("[Stage 7] Expected late usage_events.target_window_id IS NULL, got %q", *lateTargetWin)
	}
	if adjDetail.SourceEventID != lateResp.GetTransactionId() ||
		adjDetail.ClosedWindowID != window1ID ||
		adjDetail.EffectiveWindowID != window2ID ||
		adjDetail.Amount != liveLateEventUnits ||
		adjDetail.Reason != string(domain.AdjustmentReasonLateArrival) {
		t.Fatalf("[Stage 7] Unexpected late_adjustments row: %+v", adjDetail)
	}

	snapAfterLate, err := testutil.GetWindowSnapshotSummary(ctx, h.Repo, fx.TenantUUID, window1ID)
	if err != nil {
		t.Fatalf("[Stage 7] Failed reading snapshot: %v", err)
	}
	if snapAfterLate.PayloadChecksum != sealedHash {
		t.Fatalf("[Stage 7] VIOLATION (INV-08): Closed window hash mutated from %s to %s",
			sealedHash, snapAfterLate.PayloadChecksum)
	}
	if snapAfterLate.TotalAmount != sealedTotal {
		t.Fatalf("[Stage 7] VIOLATION (INV-08): Closed window total mutated from %d to %d",
			sealedTotal, snapAfterLate.TotalAmount)
	}

	testutil.AssertImmutabilityTriggers(ctx, t, h.Repo, fx.TenantUUID, window1ID, sealedTotal, true)
}

func TestLiveE2E_InFlightClosingWindowRace_AutoProvisionsEffectiveWindow(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-closing-race",
		AccountID:  "acct-synth-closing-race-01",
		MeterID:    livePipeMeterID,
		QuotaLimit: livePipeQuotaLimit,
	})

	now := time.Now().UTC()
	t0 := now.Add(-liveWindowTwoHoursAgo).Truncate(time.Second)
	t1 := t0.Add(liveWindowOneHourSpan)
	watermarkT1 := t1.Add(testutil.DefaultGracePeriod)

	window1ID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID:    fx.TenantUUID,
		WindowID:      "win-synth-race-01",
		MeterID:       fx.MeterID,
		StartTime:     t0,
		EndTime:       t1,
		WatermarkTime: watermarkT1,
	})

	topic, producer := testutil.NewLiveProducer(t, "topic-synth-race")
	admCB := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{})
	admEngine := admission.NewEngine(h.RedisClient, h.Repo, admCB, admission.EngineConfig{Timeout: liveAdmissionTimeout})
	ingestHandler := grpcservice.NewIngestHandler(admEngine, producer, h.Repo, testutil.NewIdempotencyAdapter(admEngine), zap.NewNop())

	raceResp, err := ingestHandler.IngestUsage(ctx, new(ingestv1.IngestUsageRequest{
		TenantId:       fx.TenantUUID.String(),
		AccountId:      fx.AccountID,
		MeterId:        fx.MeterID,
		IdempotencyKey: "idem-synth-race-inflight-001",
		DeltaMicro:     liveRaceUnits,
		EventTime:      timestamppb.New(t0.Add(liveRaceEventOffset)),
	}))
	if err != nil || !raceResp.GetAdmitted() {
		t.Fatalf("expected pre-close ingest to succeed, got resp=%+v err=%v", raceResp, err)
	}

	closerDaemon, err := closer.NewDaemon(closer.DefaultConfig(), h.Repo, closer.ZeroLagChecker{}, zap.NewNop())
	if err != nil {
		t.Fatalf("failed creating closer daemon: %v", err)
	}
	if _, evalErr := closerDaemon.EvaluateAndCloseWindows(ctx, watermarkT1.Add(time.Minute)); evalErr != nil {
		t.Fatalf("expected %s to close cleanly, err=%v", window1ID, evalErr)
	}
	closedWin, err := h.Repo.GetBillingWindow(ctx, fx.TenantUUID, window1ID)
	if err != nil || closedWin.Status != domain.WindowStateClosed {
		t.Fatalf("expected %s status CLOSED, got %+v err=%v", window1ID, closedWin, err)
	}

	testutil.StartLiveConsumer(ctx, t, h.Repo, topic, "", kafka.ConsumerConfig{})

	var adjCount int
	testutil.Eventually(t, liveEventuallyTimeout, liveEventuallyPoll, func() bool {
		adjCount, _ = testutil.CountLateAdjustmentsByTenant(ctx, h.Repo, fx.TenantUUID)
		return adjCount == 1
	})
	if adjCount != 1 {
		t.Fatalf("expected 1 late_adjustments row for in-flight closing-window race, got %d", adjCount)
	}

	targetWin, err := testutil.GetUsageEventTargetWindow(ctx, h.Repo, fx.TenantUUID, raceResp.GetTransactionId())
	if err != nil {
		t.Fatalf("failed verifying race usage_event row: %v", err)
	}
	adjDetail, err := testutil.GetLateAdjustmentDetails(ctx, h.Repo, fx.TenantUUID)
	if err != nil {
		t.Fatalf("failed verifying race late_adjustments row: %v", err)
	}
	effWin, err := h.Repo.GetBillingWindow(ctx, fx.TenantUUID, adjDetail.EffectiveWindowID)
	if err != nil {
		t.Fatalf("failed verifying effective billing window: %v", err)
	}
	if targetWin != nil {
		t.Fatalf("expected target_window_id IS NULL on late race event, got %q", *targetWin)
	}
	if adjDetail.ClosedWindowID != window1ID ||
		adjDetail.EffectiveWindowID == "" ||
		adjDetail.EffectiveWindowID == window1ID ||
		effWin.Status != domain.WindowStateOpen {
		t.Fatalf("expected distinct OPEN auto-provisioned effective window != %s, got closed=%s effective=%s status=%s",
			window1ID, adjDetail.ClosedWindowID, adjDetail.EffectiveWindowID, effWin.Status)
	}
}

func TestLiveE2E_DegradedAndFlushAll_SequentialRetryIdempotency_Charges1x(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-degraded-idem",
		AccountID:  "acct-synth-degraded-idem-01",
		MeterID:    livePipeMeterID,
		QuotaLimit: liveDegradedQuotaLimit,
	})

	topic, baseProducer := testutil.NewLiveProducer(t, "topic-synth-idem-pipe")
	prodWrapper := new(failingThenWorkingProducer{inner: baseProducer})

	degradedCB := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{})
	degradedCB.Trip()
	degradedEngine := admission.NewEngine(nil, h.Repo, degradedCB, admission.EngineConfig{Timeout: liveAdmissionTimeout})
	degradedHandler := grpcservice.NewIngestHandler(degradedEngine, prodWrapper, h.Repo, testutil.NewIdempotencyAdapter(degradedEngine), zap.NewNop())

	req := new(ingestv1.IngestUsageRequest{
		TenantId:       fx.TenantUUID.String(),
		AccountId:      fx.AccountID,
		MeterId:        fx.MeterID,
		IdempotencyKey: "idem-synth-deg-seq-retry-001",
		DeltaMicro:     liveDegradedDelta,
		EventTime:      timestamppb.Now(),
	})

	prodWrapper.failFirst.Store(true)
	if _, fErr := degradedHandler.IngestUsage(ctx, req); fErr == nil {
		t.Fatal("expected error when Kafka produce fails")
	}
	qbAfterFail, err := h.Repo.GetQuotaBalance(ctx, fx.TenantUUID, fx.AccountID, fx.MeterID)
	if err != nil || qbAfterFail.ConsumedAmount != 0 {
		t.Fatalf("expected consumed_amount=0 after Kafka failure refund, got %+v err=%v", qbAfterFail, err)
	}

	resp1, err := degradedHandler.IngestUsage(ctx, req)
	if err != nil || !resp1.GetAdmitted() {
		t.Fatalf("expected retry #1 after transient Kafka failure to admit, resp=%+v err=%v", resp1, err)
	}
	resp2, err := degradedHandler.IngestUsage(ctx, req)
	if err != nil || !resp2.GetAdmitted() {
		t.Fatalf("expected duplicate retry #2 to return idempotent ADMITTED, resp=%+v err=%v", resp2, err)
	}
	resp3, err := degradedHandler.IngestUsage(ctx, req)
	if err != nil || !resp3.GetAdmitted() {
		t.Fatalf("expected duplicate retry #3 to return idempotent ADMITTED, resp=%+v err=%v", resp3, err)
	}
	if resp1.GetTransactionId() != resp2.GetTransactionId() || resp1.GetTransactionId() != resp3.GetTransactionId() {
		t.Fatalf("INV-01 VIOLATION: divergent TransactionIds across degraded sequential retries: %s / %s / %s",
			resp1.GetTransactionId(), resp2.GetTransactionId(), resp3.GetTransactionId())
	}

	qbAfterDegradedRetries, err := h.Repo.GetQuotaBalance(ctx, fx.TenantUUID, fx.AccountID, fx.MeterID)
	if err != nil {
		t.Fatalf("GetQuotaBalance failed: %v", err)
	}
	if qbAfterDegradedRetries.ConsumedAmount != liveDegradedDelta {
		t.Fatalf("INV-01 VIOLATION: expected consumed_amount == %d (1x), got %d", liveDegradedDelta, qbAfterDegradedRetries.ConsumedAmount)
	}

	normalCB := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{})
	normalEngine := admission.NewEngine(h.RedisClient, h.Repo, normalCB, admission.EngineConfig{Timeout: liveAdmissionTimeout})
	normalHandler := grpcservice.NewIngestHandler(normalEngine, baseProducer, h.Repo, testutil.NewIdempotencyAdapter(normalEngine), zap.NewNop())

	testutil.StartLiveConsumer(ctx, t, h.Repo, topic, "", kafka.ConsumerConfig{})

	hotReq := new(ingestv1.IngestUsageRequest{
		TenantId:       fx.TenantUUID.String(),
		AccountId:      fx.AccountID,
		MeterId:        fx.MeterID,
		IdempotencyKey: "idem-synth-flushall-seq-retry-002",
		DeltaMicro:     liveHotDelta,
		EventTime:      timestamppb.Now(),
	})
	hotResp1, err := normalHandler.IngestUsage(ctx, hotReq)
	if err != nil || !hotResp1.GetAdmitted() {
		t.Fatalf("hotReq 1 failed: %v", err)
	}

	testutil.Eventually(t, liveEventuallyTimeout, liveEventuallyPoll, func() bool {
		qb, qErr := h.Repo.GetQuotaBalance(ctx, fx.TenantUUID, fx.AccountID, fx.MeterID)
		return qErr == nil && qb.ConsumedAmount == liveExpectedCombinedTotal
	})

	if flushErr := h.RedisClient.FlushAll(ctx).Err(); flushErr != nil {
		t.Fatalf("Redis FlushAll failed: %v", flushErr)
	}
	hotResp2, err := normalHandler.IngestUsage(ctx, hotReq)
	if err != nil || !hotResp2.GetAdmitted() {
		t.Fatalf("hotReq 2 after FLUSHALL failed: %v", err)
	}
	if hotResp2.GetTransactionId() != hotResp1.GetTransactionId() {
		t.Fatalf("expected identical TransactionId after FLUSHALL, got %s vs %s", hotResp2.GetTransactionId(), hotResp1.GetTransactionId())
	}

	qbFinal, err := h.Repo.GetQuotaBalance(ctx, fx.TenantUUID, fx.AccountID, fx.MeterID)
	if err != nil || qbFinal.ConsumedAmount != liveExpectedCombinedTotal {
		t.Fatalf("expected consumed_amount to remain %d after FLUSHALL retry, got %+v err=%v", liveExpectedCombinedTotal, qbFinal, err)
	}
}

func TestLiveE2E_PostgresAppRole_LeastPrivilegeAndLogin(t *testing.T) {
	t.Setenv(liveMigrationURLEnv, testutil.ResolvePostgresURL())
	ctx := t.Context()

	if migErr := server.RunCLI(ctx, []string{liveCLIMigrateSubcmd}); migErr != nil {
		t.Fatalf("expected lateledger migrate to succeed, got: %v", migErr)
	}

	appPool, err := pgxpool.New(ctx, testutil.ResolveAppPostgresURL())
	if err != nil {
		t.Fatalf("failed creating app role pool: %v", err)
	}
	t.Cleanup(appPool.Close)

	if pingErr := appPool.Ping(ctx); pingErr != nil {
		t.Fatalf("app role failed login/ping against live Postgres: %v", pingErr)
	}

	tables := [...]string{
		testutil.TableUsageEvents,
		testutil.TableBillingWindows,
		testutil.TableWindowSnapshots,
		testutil.TableLateAdjustments,
	}
	type privCase struct {
		name, query string
	}
	cases := make([]privCase, 0, len(tables)*livePrivCasesPerTable)
	for _, tbl := range tables {
		cases = append(cases,
			privCase{name: "DELETE_" + tbl, query: testutil.DeleteTableQueries[tbl]},
			privCase{name: "TRUNCATE_" + tbl, query: testutil.TruncateTableQueries[tbl]},
		)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if denyErr := testutil.AssertTablePrivilegeDenied(ctx, appPool, tc.query); denyErr != nil {
				t.Fatal(denyErr)
			}
		})
	}
}
