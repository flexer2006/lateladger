//go:build integration

package e2e

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/internal/domain"
	grpcservice "github.com/flexer2006/lateledger/internal/grpc"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	chaosMeterID             = "meter-synth-chaos-001"
	chaosQuotaMedium         = testutil.MicroUnit(50_000_000)
	chaosQuotaLarge          = testutil.MicroUnit(100_000_000)
	chaosFlushTotalReqs      = 30
	chaosFlushTriggerIdx     = 10
	chaosUnitsOneMillion     = int64(1_000_000)
	chaosUnitsFiftyThousand  = int64(50_000)
	chaosUnitsHundredK       = int64(100_000)
	chaosUnitsFiveMillion    = int64(5_000_000)
	chaosOutageRequests      = 10
	chaosStampedeGoroutines  = 500
	chaosInboxBatchSize      = 50
	chaosDrainRequests       = 30
	chaosUnreachableTimeout  = 20 * time.Millisecond
	chaosCBResetTimeout      = 100 * time.Millisecond
	chaosCBAdvanceDuration   = 150 * time.Millisecond
	chaosRecoveryTimeout     = 50 * time.Millisecond
	chaosStampedeRPCTimeout  = 10 * time.Second
	chaosFlushTimeout        = 3 * time.Second
	chaosPollTimeout         = 5 * time.Second
	chaosDrainRPCTimeout     = 3 * time.Second
	chaosRejectRPCTimeout    = 500 * time.Millisecond
	chaosDrainFlushTimeout   = 5 * time.Second
	chaosEventuallyTimeout   = 10 * time.Second
	chaosEventuallyPoll      = 10 * time.Millisecond
	chaosDecimalBase         = 10
	chaosBitSize64           = 64
	chaosWindowThreeHoursAgo = 3 * time.Hour
	chaosWindowTwoHours      = 2 * time.Hour
	chaosWindowOneHour       = time.Hour
	chaosEventMidWindow      = 30 * time.Minute
)

func TestChaos_RedisFlushAll_MidStream(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-chaos-flush",
		AccountID:  "acct-synth-chaos-flush-01",
		MeterID:    chaosMeterID,
		QuotaLimit: chaosQuotaMedium,
	})

	now := testutil.SynthEpoch
	testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-chaos-flush",
		MeterID:    fx.MeterID,
		StartTime:  now.Add(-chaosWindowOneHour),
		EndTime:    now.Add(chaosWindowOneHour),
	})

	purgeTenantRedisKeys := func() error {
		pattern := fmt.Sprintf("{%s:%s}*", fx.TenantUUID.String(), fx.AccountID)
		keys, kErr := h.RedisClient.Keys(ctx, pattern).Result()
		if kErr == nil && len(keys) > 0 {
			return h.RedisClient.Del(ctx, keys...).Err()
		}
		return h.RedisClient.Del(ctx, admission.QuotaKey(fx.TenantUUID, fx.AccountID, fx.MeterID)).Err()
	}

	var successCount atomic.Int32
	var errorCount atomic.Int32
	var flushTriggered atomic.Bool

	testutil.RunConcurrent(chaosFlushTotalReqs, func(i int) {
		if i == chaosFlushTriggerIdx && flushTriggered.CompareAndSwap(false, true) {
			_ = purgeTenantRedisKeys()
		}

		res, aErr := h.Admission.AdmitEvent(ctx, fx.TenantUUID, fx.AccountID, fx.MeterID, chaosUnitsOneMillion)
		if aErr != nil {
			errorCount.Add(1)
			return
		}
		if res.Admitted {
			successCount.Add(1)
		}
	})

	if errs := errorCount.Load(); errs != 0 {
		t.Fatalf("[Chaos 1] Encountered %d errors during Redis cache loss; expected 0 (INV-04)", errs)
	}
	if okCount := successCount.Load(); okCount != chaosFlushTotalReqs {
		t.Fatalf("[Chaos 1] Expected %d admissions within initial quota limit, got %d", chaosFlushTotalReqs, okCount)
	}

	qb, err := h.Repo.GetQuotaBalance(ctx, fx.TenantUUID, fx.AccountID, fx.MeterID)
	if err != nil {
		t.Fatalf("[Chaos 1] Failed reading quota balance in PostgreSQL: %v", err)
	}
	if remaining := qb.AllocatedAmount - qb.ConsumedAmount; remaining > 0 {
		if err = h.Repo.IncrementQuotaConsumed(ctx, nil, fx.TenantUUID, fx.AccountID, fx.MeterID, remaining); err != nil {
			t.Fatalf("[Chaos 1] Failed setting depleted balance in PostgreSQL: %v", err)
		}
	}

	if pErr := purgeTenantRedisKeys(); pErr != nil {
		t.Fatalf("[Chaos 1] Failed purging tenant Redis keys: %v", pErr)
	}

	coldRes, err := h.Admission.AdmitEvent(ctx, fx.TenantUUID, fx.AccountID, fx.MeterID, chaosUnitsOneMillion)
	if err != nil {
		t.Fatalf("[Chaos 1] Unexpected error on cold cache admission: %v", err)
	}
	if coldRes.Admitted {
		t.Fatalf("[Chaos 1] OVER-ADMISSION VIOLATION (INV-02 & INV-04): Cold Redis cache admitted request when PostgreSQL balance was 0!")
	}
	if coldRes.Reason != admission.ReasonQuotaExceeded {
		t.Fatalf("[Chaos 1] Expected %s on depleted cold cache, got: %s", admission.ReasonQuotaExceeded, coldRes.Reason)
	}
}

func TestChaos_RedisOutage_FallbackAndEpochBump(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-chaos-outage",
		AccountID:  "acct-synth-chaos-outage-01",
		MeterID:    chaosMeterID,
		QuotaLimit: chaosQuotaLarge,
	})

	now := testutil.SynthEpoch
	testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-chaos-outage",
		MeterID:    fx.MeterID,
		StartTime:  now.Add(-chaosWindowOneHour),
		EndTime:    now.Add(chaosWindowOneHour),
	})

	initRes, err := h.Admission.AdmitEvent(ctx, fx.TenantUUID, fx.AccountID, fx.MeterID, chaosUnitsOneMillion)
	if err != nil || !initRes.Admitted || initRes.Degraded {
		t.Fatalf("[Chaos 2] Initial Redis admission failed or was unexpectedly degraded: %+v, err: %v", initRes, err)
	}

	unreachableRdb := redis.NewClient(new(redis.Options{
		Addr:                  testutil.ClosedLoopbackAddr(t),
		DialTimeout:           chaosUnreachableTimeout,
		ReadTimeout:           chaosUnreachableTimeout,
		WriteTimeout:          chaosUnreachableTimeout,
		ContextTimeoutEnabled: true,
	}))
	t.Cleanup(func() { _ = unreachableRdb.Close() })

	var virtualClockNs atomic.Int64
	virtualClockNs.Store(now.UnixNano())
	outageCB := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
		FailureThreshold: benchCBFailureThreshold,
		ResetTimeout:     chaosCBResetTimeout,
		NowFunc: func() time.Time {
			return time.Unix(0, virtualClockNs.Load())
		},
	})
	outageEngine := admission.NewEngine(unreachableRdb, h.Repo, outageCB, admission.EngineConfig{
		Timeout: chaosUnreachableTimeout,
	})

	var degradedCount int
	for i := range chaosOutageRequests {
		res, aErr := outageEngine.AdmitEvent(ctx, fx.TenantUUID, fx.AccountID, fx.MeterID, chaosUnitsOneMillion)
		if aErr != nil {
			t.Fatalf("[Chaos 2] Request %d failed with error during outage: %v (INV-05 violation: zero 500s expected)", i, aErr)
		}
		if !res.Admitted {
			t.Fatalf("[Chaos 2] Request %d unexpectedly rejected", i)
		}
		if res.Degraded {
			degradedCount++
		}
	}

	if degradedCount != chaosOutageRequests {
		t.Fatalf("[Chaos 2] Expected all %d requests during outage to be Degraded, got %d", chaosOutageRequests, degradedCount)
	}
	if outageCB.State() != admission.StateOpen {
		t.Fatalf("[Chaos 2] Expected circuit breaker state OPEN, got %s", outageCB.State())
	}

	acc, err := h.Repo.GetAccount(ctx, fx.TenantUUID, fx.AccountID)
	if err != nil {
		t.Fatalf("[Chaos 2] Failed reading account: %v", err)
	}
	if acc.AdmissionEpoch <= 1 {
		t.Fatalf("[Chaos 2] Expected admission epoch > 1 after PostgreSQL fallback, got %d", acc.AdmissionEpoch)
	}

	virtualClockNs.Add(int64(chaosCBAdvanceDuration))
	if outageCB.State() != admission.StateHalfOpen {
		t.Fatalf("[Chaos 2] Expected circuit breaker state HALF_OPEN after reset timeout, got %s", outageCB.State())
	}

	recoveredEngine := admission.NewEngine(h.RedisClient, h.Repo, outageCB, admission.EngineConfig{
		Timeout: chaosRecoveryTimeout,
	})
	if rErr := recoveredEngine.RehydrateQuota(ctx, fx.TenantUUID, fx.AccountID, fx.MeterID); rErr != nil {
		t.Fatalf("[Chaos 2] Failed recovery rehydration: %v", rErr)
	}

	for i := range admission.DefaultSuccessThreshold {
		recovRes, recovErr := recoveredEngine.AdmitEvent(ctx, fx.TenantUUID, fx.AccountID, fx.MeterID, chaosUnitsOneMillion)
		if recovErr != nil {
			t.Fatalf("[Chaos 2] Recovery admission %d failed: %v", i, recovErr)
		}
		if !recovRes.Admitted {
			t.Fatalf("[Chaos 2] Recovery admission %d was rejected: %+v", i, recovRes)
		}
		if recovRes.Degraded {
			t.Fatalf("[Chaos 2] Recovery admission %d unexpectedly degraded: %+v", i, recovRes)
		}
		if recovRes.CurrentEpoch < acc.AdmissionEpoch {
			t.Fatalf("[Chaos 2] Recovery admission %d epoch %d < PostgreSQL authoritative epoch %d (fencing failure)",
				i, recovRes.CurrentEpoch, acc.AdmissionEpoch)
		}
	}

	if outageCB.State() != admission.StateClosed {
		t.Fatalf("[Chaos 2] Expected circuit breaker state CLOSED after %d successful probes, got %s",
			admission.DefaultSuccessThreshold, outageCB.State())
	}
}

func TestChaos_ConcurrentStampede_Idempotency(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-chaos-stampede",
		AccountID:  "acct-synth-stampede-01",
		MeterID:    chaosMeterID,
		QuotaLimit: chaosQuotaLarge,
	})

	_, producer := testutil.NewLiveProducer(t, "topic-synth-stampede")
	handler := grpcservice.NewIngestHandler(h.Admission, producer, h.Repo, testutil.NewIdempotencyAdapter(h.Admission), zap.NewNop())
	srv := testutil.StartGRPCServer(t, handler)

	const stampedeIdemKey = "idem-synth-stampede-500"
	eventTime := time.Now().UTC()

	type callResult struct {
		err      error
		txID     string
		admitted bool
	}
	results := make([]callResult, chaosStampedeGoroutines)

	testutil.RunConcurrent(chaosStampedeGoroutines, func(i int) {
		reqCtx, cancel := context.WithTimeout(ctx, chaosStampedeRPCTimeout)
		defer cancel()
		reqCtx = metadata.AppendToOutgoingContext(reqCtx, testutil.TraceParentHeader, testutil.GenerateTraceParent())

		resp, cErr := srv.Client.IngestUsage(reqCtx, new(ingestv1.IngestUsageRequest{
			TenantId:       fx.TenantUUID.String(),
			AccountId:      fx.AccountID,
			MeterId:        fx.MeterID,
			IdempotencyKey: stampedeIdemKey,
			DeltaMicro:     chaosUnitsFiftyThousand,
			EventTime:      timestamppb.New(eventTime),
		}))

		if cErr != nil {
			results[i] = callResult{err: cErr}
		} else {
			results[i] = callResult{admitted: resp.GetAdmitted(), txID: resp.GetTransactionId()}
		}
	})

	var canonicalTxID string
	for i, res := range results {
		if res.err != nil {
			t.Fatalf("[Chaos 3] Goroutine %d failed with error: %v (INV-01)", i, res.err)
		}
		if !res.admitted {
			t.Fatalf("[Chaos 3] Goroutine %d was not admitted", i)
		}
		if canonicalTxID == "" {
			canonicalTxID = res.txID
		} else if res.txID != canonicalTxID {
			t.Fatalf("[Chaos 3] Non-deterministic transaction ID: goroutine %d got %s, expected %s",
				i, res.txID, canonicalTxID)
		}
	}

	flushCtx, cancelFlush := context.WithTimeout(ctx, chaosFlushTimeout)
	defer cancelFlush()
	_ = producer.Flush(flushCtx)

	quotaKey := admission.QuotaKey(fx.TenantUUID, fx.AccountID, fx.MeterID)
	curBalStr, err := h.RedisClient.HGet(ctx, quotaKey, testutil.RedisBalanceField).Result()
	if err != nil {
		t.Fatalf("[Chaos 3] Failed querying Redis balance: %v", err)
	}
	curBal, err := strconv.ParseInt(curBalStr, chaosDecimalBase, chaosBitSize64)
	if err != nil {
		t.Fatalf("[Chaos 3] Failed parsing Redis balance %q: %v", curBalStr, err)
	}
	expectedRemaining := int64(fx.QuotaLimit) - chaosUnitsFiftyThousand
	if curBal != expectedRemaining {
		t.Fatalf("[Chaos 3] Quota double-deducted! Expected remaining %d, got %d (INV-01 violation)",
			expectedRemaining, curBal)
	}
}

func TestChaos_KafkaConsumerCrash_InboxDeduplication(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	topic := testutil.NextSyntheticID("topic-synth-inbox-crash")
	consumerGroup := testutil.NextSyntheticID("grp-synth-inbox-crash")
	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   testutil.NextSyntheticID("tenant-synth-inbox"),
		AccountID:  testutil.NextSyntheticID("acct-synth-inbox"),
		MeterID:    chaosMeterID,
		QuotaLimit: chaosQuotaLarge,
	})

	if acc, found, accErr := h.Store.GetAccount(ctx, fx.TenantID, fx.AccountID); accErr != nil || !found || acc == nil {
		t.Fatalf("[Chaos 4] Account %s was not found in database after seeding: %v", fx.AccountID, accErr)
	}

	now := testutil.SynthEpoch
	windowID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-inbox-open",
		MeterID:    fx.MeterID,
		StartTime:  now.Add(-chaosWindowOneHour),
		EndTime:    now.Add(chaosWindowOneHour),
	})

	producerClient, err := testutil.NewLiveKafkaClient(
		kgo.DefaultProduceTopic(topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		t.Fatalf("[Chaos 4] Failed creating producer client: %v", err)
	}
	t.Cleanup(producerClient.Close)
	codec := kafka.NewJSONCodec()

	var produceWg sync.WaitGroup
	for i := range chaosInboxBatchSize {
		event := new(domain.UsageEvent{
			EventID:        uuid.NewV7().String(),
			TenantID:       fx.TenantUUID,
			AccountID:      fx.AccountID,
			MeterID:        fx.MeterID,
			Amount:         chaosUnitsHundredK,
			IdempotencyKey: fmt.Sprintf("idem-synth-inbox-crash-%03d", i),
			EventTime:      now.Add(time.Duration(i) * time.Second),
			ArrivalTime:    now,
			TargetWindowID: windowID,
			Status:         domain.UsageEventStatusAccepted,
			CreatedAt:      now,
		})
		data, encErr := codec.Encode(event)
		if encErr != nil {
			t.Fatalf("[Chaos 4] Encode failed: %v", encErr)
		}
		record := new(kgo.Record{
			Topic: topic,
			Key:   []byte(fx.TenantID + ":" + fx.AccountID),
			Value: data,
		})
		produceWg.Go(func() {
			if pErr := producerClient.ProduceSync(ctx, record).FirstErr(); pErr != nil {
				t.Errorf("[Chaos 4] Produce failed: %v", pErr)
			}
		})
	}
	produceWg.Wait()

	consumerClient1, err := testutil.NewLiveKafkaClient(
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(consumerGroup),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		t.Fatalf("[Chaos 4] Failed creating consumer 1 client: %v", err)
	}
	var closeConsumer1Once sync.Once
	closeConsumer1 := func() {
		closeConsumer1Once.Do(func() {
			consumerClient1.AllowRebalance()
			consumerClient1.Close()
		})
	}
	t.Cleanup(closeConsumer1)

	pollCtx, cancelPoll := context.WithTimeout(ctx, chaosPollTimeout)
	defer cancelPoll()
	fetches := consumerClient1.PollRecords(pollCtx, chaosInboxBatchSize)
	if pollErr := fetches.Err0(); pollErr != nil {
		t.Fatalf("[Chaos 4] Poll error: %v", pollErr)
	}

	var fetchedRecords []*kgo.Record
	iter := fetches.RecordIter()
	for !iter.Done() {
		fetchedRecords = append(fetchedRecords, iter.Next())
	}
	if len(fetchedRecords) != chaosInboxBatchSize {
		t.Fatalf("[Chaos 4] Expected %d polled records, got %d", chaosInboxBatchSize, len(fetchedRecords))
	}

	processor := kafka.NewBatchProcessor(h.Repo, codec, consumerGroup, topic)
	partition := fetchedRecords[0].Partition

	if procErr := processor.ProcessPartitionBatch(ctx, partition, fetchedRecords); procErr != nil {
		t.Fatalf("[Chaos 4] Batch processing failed: %v", procErr)
	}

	closeConsumer1()

	consumerClient2, err := testutil.NewLiveKafkaClient(
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			topic: {partition: kgo.NewOffset().At(0)},
		}),
	)
	if err != nil {
		t.Fatalf("[Chaos 4] Failed creating consumer 2 client: %v", err)
	}
	t.Cleanup(consumerClient2.Close)

	pollCtx2, cancelPoll2 := context.WithTimeout(ctx, chaosPollTimeout)
	defer cancelPoll2()
	fetches2 := consumerClient2.PollRecords(pollCtx2, chaosInboxBatchSize)
	var redeliveredRecords []*kgo.Record
	iter2 := fetches2.RecordIter()
	for !iter2.Done() {
		redeliveredRecords = append(redeliveredRecords, iter2.Next())
	}

	processor2 := kafka.NewBatchProcessor(h.Repo, codec, consumerGroup, topic)
	if procErr := processor2.ProcessPartitionBatch(ctx, partition, redeliveredRecords); procErr != nil {
		t.Fatalf("[Chaos 4] Consumer 2 processing redelivered batch failed: %v", procErr)
	}

	eventCount, err := testutil.CountUsageEventsByTenant(ctx, h.Repo, fx.TenantUUID)
	if err != nil {
		t.Fatalf("[Chaos 4] Querying usage_events failed: %v", err)
	}
	if eventCount != chaosInboxBatchSize {
		t.Fatalf("[Chaos 4] Expected exactly %d events in PostgreSQL, got %d (INV-06 duplicate count violation)",
			chaosInboxBatchSize, eventCount)
	}
	sumAmount, err := h.Store.GetTotalConsumedUnits(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[Chaos 4] Querying total consumed units failed: %v", err)
	}
	expectedTotalAmount := testutil.MicroUnit(chaosInboxBatchSize * chaosUnitsHundredK)
	if sumAmount != expectedTotalAmount {
		t.Fatalf("[Chaos 4] Expected sum amount %d, got %d (INV-06 double charge violation)",
			expectedTotalAmount, sumAmount)
	}
}

func TestChaos_ClosedWindow_DirectMutationRejected(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-chaos-immut",
		AccountID:  "acct-synth-chaos-immut-01",
		MeterID:    chaosMeterID,
		QuotaLimit: chaosQuotaMedium,
	})

	t0 := testutil.SynthEpoch.Add(-chaosWindowThreeHoursAgo)
	t1 := t0.Add(chaosWindowOneHour)
	windowID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-chaos-immut-01",
		MeterID:    fx.MeterID,
		StartTime:  t0,
		EndTime:    t1,
	})

	evTime := t0.Add(chaosEventMidWindow)
	if rErr := h.Repo.RecordUsageEvent(ctx, nil, new(domain.UsageEvent{
		EventID:        uuid.NewV7().String(),
		TenantID:       fx.TenantUUID,
		AccountID:      fx.AccountID,
		MeterID:        fx.MeterID,
		Amount:         chaosUnitsFiveMillion,
		IdempotencyKey: "idem-synth-immut-01",
		EventTime:      evTime,
		ArrivalTime:    evTime,
		TargetWindowID: windowID,
		Status:         domain.UsageEventStatusAccepted,
		CreatedAt:      evTime,
	})); rErr != nil {
		t.Fatalf("[Chaos 5] Failed recording event: %v", rErr)
	}

	if _, err := h.Repo.CloseWindowSerializable(ctx, fx.TenantUUID, windowID); err != nil {
		t.Fatalf("[Chaos 5] Failed closing window: %v", err)
	}

	originalSummary, err := testutil.GetWindowSnapshotSummary(ctx, h.Repo, fx.TenantUUID, windowID)
	if err != nil {
		t.Fatalf("[Chaos 5] Failed querying snapshot: %v", err)
	}

	testutil.AssertImmutabilityTriggers(ctx, t, h.Repo, fx.TenantUUID, windowID, originalSummary.TotalAmount, false)

	postSummary, err := testutil.GetWindowSnapshotSummary(ctx, h.Repo, fx.TenantUUID, windowID)
	if err != nil {
		t.Fatalf("[Chaos 5] Failed querying snapshot post-attack: %v", err)
	}
	if postSummary.TotalAmount != originalSummary.TotalAmount || postSummary.PayloadChecksum != originalSummary.PayloadChecksum {
		t.Fatalf("[Chaos 5] Snapshot corrupted! Original (%d, %s), Post-attack (%d, %s)",
			originalSummary.TotalAmount, originalSummary.PayloadChecksum, postSummary.TotalAmount, postSummary.PayloadChecksum)
	}
}

func TestChaos_CrossTenantRLS_Isolation(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	const sharedAcctID = "acct-synth-rls-shared-001"
	fxFirst := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   testutil.NextSyntheticID("tenant-synth-rls-a"),
		AccountID:  sharedAcctID,
		MeterID:    chaosMeterID,
		QuotaLimit: 0,
	})
	fxSecond := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   testutil.NextSyntheticID("tenant-synth-rls-b"),
		AccountID:  sharedAcctID,
		MeterID:    chaosMeterID,
		QuotaLimit: chaosQuotaMedium,
	})

	now := testutil.SynthEpoch
	if err := h.Repo.RecordUsageEvent(ctx, nil, new(domain.UsageEvent{
		EventID:        uuid.NewV7().String(),
		TenantID:       fxFirst.TenantUUID,
		AccountID:      sharedAcctID,
		MeterID:        chaosMeterID,
		Amount:         chaosUnitsOneMillion,
		IdempotencyKey: "idem-synth-rls-01",
		EventTime:      now,
		ArrivalTime:    now,
		Status:         domain.UsageEventStatusAccepted,
		CreatedAt:      now,
	})); err != nil {
		t.Fatalf("[Chaos 6] Failed recording first tenant event: %v", err)
	}

	testutil.WithAppRole(ctx, t, h.DBPool, func(conn *pgxpool.Conn) {
		var countUnset int
		if err := conn.QueryRow(ctx, testutil.CountUsageEventsAllSQL).Scan(&countUnset); err != nil {
			t.Fatalf("[Chaos 6] Query with unset session failed: %v", err)
		}
		if countUnset != 0 {
			t.Fatalf("[Chaos 6] RLS breach! Unset session returned %d rows, expected 0 (fail-closed)", countUnset)
		}

		var countEmpty int
		_, _ = conn.Exec(ctx, testutil.SetTenantConfigSQL, "", false)
		if err := conn.QueryRow(ctx, testutil.CountUsageEventsAllSQL).Scan(&countEmpty); err != nil {
			t.Fatalf("[Chaos 6] Query with empty session failed: %v", err)
		}
		if countEmpty != 0 {
			t.Fatalf("[Chaos 6] RLS breach! Empty session returned %d rows, expected 0 (fail-closed)", countEmpty)
		}

		_, _ = conn.Exec(ctx, testutil.SetTenantConfigSQL, fxSecond.TenantUUID.String(), true)
		var countCross int
		if err := conn.QueryRow(ctx, testutil.CountUsageEventsAllSQL).Scan(&countCross); err != nil {
			t.Fatalf("[Chaos 6] Cross-tenant query failed: %v", err)
		}
		if countCross != 0 {
			t.Fatalf("[Chaos 6] RLS breach! Second tenant saw %d rows belonging to first tenant", countCross)
		}

		tag, err := conn.Exec(ctx, testutil.UpdateUsageEventsZeroByTenantSQL, fxFirst.TenantUUID)
		if err != nil {
			t.Fatalf("[Chaos 6] Cross-tenant update query failed: %v", err)
		}
		if tag.RowsAffected() != 0 {
			t.Fatalf("[Chaos 6] RLS breach! Second tenant updated %d rows belonging to first tenant", tag.RowsAffected())
		}
	})

	_ = h.Admission.RehydrateQuota(ctx, fxFirst.TenantUUID, sharedAcctID, chaosMeterID)
	_ = h.Admission.RehydrateQuota(ctx, fxSecond.TenantUUID, sharedAcctID, chaosMeterID)

	firstRes, err := h.Admission.AdmitEvent(ctx, fxFirst.TenantUUID, sharedAcctID, chaosMeterID, chaosUnitsOneMillion)
	if err != nil {
		t.Fatalf("[Chaos 6] First tenant admission call failed: %v", err)
	}
	if firstRes.Admitted {
		t.Fatalf("[Chaos 6] First tenant was admitted despite zero quota")
	}

	secondRes, err := h.Admission.AdmitEvent(ctx, fxSecond.TenantUUID, sharedAcctID, chaosMeterID, chaosUnitsOneMillion)
	if err != nil {
		t.Fatalf("[Chaos 6] Second tenant admission call failed: %v", err)
	}
	if !secondRes.Admitted {
		t.Fatalf("[Chaos 6] Second tenant was starved by first tenant exhaustion (INV-10 noisy neighbor violation)")
	}
}

func TestChaos_GracefulShutdown_SIGTERMDrain(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-chaos-drain",
		AccountID:  "acct-synth-drain-01",
		MeterID:    chaosMeterID,
		QuotaLimit: chaosQuotaLarge,
	})

	now := time.Now().UTC()
	testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-drain-01",
		MeterID:    fx.MeterID,
		StartTime:  now.Add(-chaosWindowTwoHours),
		EndTime:    now.Add(chaosWindowTwoHours),
	})

	topic, producer := testutil.NewLiveProducer(t, "topic-synth-drain")
	handler := grpcservice.NewIngestHandler(h.Admission, producer, h.Repo, testutil.NewIdempotencyAdapter(h.Admission), zap.NewNop())
	srv := testutil.StartGRPCServer(t, handler)
	stopConsumer := testutil.StartLiveConsumer(ctx, t, h.Repo, topic, "", kafka.ConsumerConfig{})

	var admittedCount int
	for i := range chaosDrainRequests {
		reqCtx, cancel := context.WithTimeout(ctx, chaosDrainRPCTimeout)
		eventTime := now.Add(-time.Duration(chaosDrainRequests-i) * time.Second)
		resp, reqErr := srv.Client.IngestUsage(reqCtx, new(ingestv1.IngestUsageRequest{
			TenantId:       fx.TenantUUID.String(),
			AccountId:      fx.AccountID,
			MeterId:        fx.MeterID,
			IdempotencyKey: fmt.Sprintf("idem-synth-drain-%03d", i),
			DeltaMicro:     chaosUnitsHundredK,
			EventTime:      timestamppb.New(eventTime),
		}))
		cancel()
		if reqErr != nil {
			t.Fatalf("[Chaos 7] IngestUsage request %d failed: %v", i, reqErr)
		}
		if resp.GetAdmitted() {
			admittedCount++
		}
	}

	if admittedCount != chaosDrainRequests {
		t.Fatalf("[Chaos 7] Expected %d admitted requests before shutdown, got %d", chaosDrainRequests, admittedCount)
	}

	srv.Server.GracefulStop()

	rejectCtx, cancelReject := context.WithTimeout(ctx, chaosRejectRPCTimeout)
	_, err := srv.Client.IngestUsage(rejectCtx, new(ingestv1.IngestUsageRequest{
		TenantId:       fx.TenantUUID.String(),
		AccountId:      fx.AccountID,
		MeterId:        fx.MeterID,
		IdempotencyKey: "idem-synth-drain-after-stop",
		DeltaMicro:     chaosUnitsHundredK,
		EventTime:      timestamppb.New(now),
	}))
	cancelReject()
	if err == nil {
		t.Fatalf("[Chaos 7] Request after GracefulStop should have failed")
	}

	flushCtx, cancelFlush := context.WithTimeout(ctx, chaosDrainFlushTimeout)
	_ = producer.Flush(flushCtx)
	cancelFlush()
	_ = producer.Close()

	var committedInPostgres int
	testutil.Eventually(t, chaosEventuallyTimeout, chaosEventuallyPoll, func() bool {
		committedInPostgres, _ = testutil.CountUsageEventsByTenant(ctx, h.Repo, fx.TenantUUID)
		return committedInPostgres >= admittedCount
	})

	stopConsumer()

	if committedInPostgres != admittedCount {
		t.Fatalf("[Chaos 7] Zero drops violation! Admitted: %d, Committed to PostgreSQL: %d (INV-11)",
			admittedCount, committedInPostgres)
	}
}
