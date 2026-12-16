//go:build integration

package invariants

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	inv06QuotaOneMillion = testutil.MicroUnit(1_000_000)
	inv06BatchSize       = 50
	inv06BatchUnits      = testutil.MicroUnit(10_000)
	inv06MixedPreCount   = 25
	inv06MixedNewCount   = 25
	inv06MixedUnits      = testutil.MicroUnit(5_000)
	inv06RaceEventCount  = 20
	inv06RaceUnits       = testutil.MicroUnit(1_000)
	inv06RaceWorkers     = 5
)

func TestInvariant_INV06_KafkaConsumerRedeliveryBatchDeduplication(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv06-01",
		AccountID:  "acct-synth-inv06-01",
		MeterID:    "meter-synth-inv06-01",
		QuotaLimit: inv06QuotaOneMillion,
	})
	expectedTotalUnits := testutil.MicroUnit(inv06BatchSize) * inv06BatchUnits

	p := startProdPipeline(t, h, "inv06-dedup")
	now := time.Now().UTC().Add(-time.Minute)

	for i := range inv06BatchSize {
		resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(
			fx,
			fmt.Sprintf("idem-synth-inv06-dedup-%03d", i),
			int64(inv06BatchUnits),
			now.Add(time.Duration(i)*time.Millisecond),
		))
		if err != nil || !resp.GetAdmitted() {
			t.Fatalf("[%s] initial ingest failed for item %d: %v",
				testutil.ErrCodeInv06ConsumerDoubleCount, i, err)
		}
	}

	records := testutil.PollKafkaRecords(ctx, t, p.Topic, inv06BatchSize)
	if len(records) != inv06BatchSize {
		t.Fatalf("[%s] expected %d records in Kafka WAL, got %d",
			testutil.ErrCodeInv06ConsumerDoubleCount, inv06BatchSize, len(records))
	}

	group := testutil.NextSyntheticID("grp-synth-inv06-dedup")
	processor := kafka.NewBatchProcessor(h.Repo, kafka.NewJSONCodec(), group, p.Topic)

	if err := processor.ProcessPartitionBatch(ctx, records[0].Partition, records); err != nil {
		t.Fatalf("[%s] initial BatchProcessor pass failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, err)
	}

	events1, err := h.Store.GetEventsForAccount(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetEventsForAccount failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, err)
	}
	if len(events1) != inv06BatchSize {
		t.Fatalf("[%s] expected %d DB rows in ledger after first pass, found %d",
			testutil.ErrCodeInv06ConsumerDoubleCount, inv06BatchSize, len(events1))
	}

	consumed1, err := h.Store.GetTotalConsumedUnits(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetTotalConsumedUnits failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, err)
	}
	if consumed1 != expectedTotalUnits {
		t.Fatalf("[%s] consumed units after first pass mismatch: expected %d, got %d",
			testutil.ErrCodeInv06ConsumerDoubleCount, expectedTotalUnits, consumed1)
	}

	if redelivErr := processor.ProcessPartitionBatch(ctx, records[0].Partition, records); redelivErr != nil {
		t.Fatalf("[%s] redelivery BatchProcessor pass failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, redelivErr)
	}

	events2, err := h.Store.GetEventsForAccount(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetEventsForAccount failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, err)
	}
	if len(events2) != inv06BatchSize {
		t.Fatalf("[%s] CRITICAL: DB row count increased from %d to %d on redelivery!",
			testutil.ErrCodeInv06ConsumerDoubleCount, inv06BatchSize, len(events2))
	}

	consumed2, err := h.Store.GetTotalConsumedUnits(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetTotalConsumedUnits failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, err)
	}
	if consumed2 != expectedTotalUnits {
		t.Fatalf("[%s] CRITICAL: Consumer double counted usage! Expected %d, got %d",
			testutil.ErrCodeInv06ConsumerDoubleCount, expectedTotalUnits, consumed2)
	}
}

func TestInvariant_INV06_MixedRedeliveryBatchPartialDuplicates(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv06-02",
		AccountID:  "acct-synth-inv06-02",
		MeterID:    "meter-synth-inv06-02",
		QuotaLimit: inv06QuotaOneMillion,
	})
	p := startProdPipeline(t, h, "inv06-mixed")
	now := time.Now().UTC().Add(-time.Minute)

	for i := range inv06MixedPreCount {
		resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(
			fx,
			fmt.Sprintf("idem-synth-inv06-mixed-pre-%02d", i),
			int64(inv06MixedUnits),
			now.Add(time.Duration(i)*time.Millisecond),
		))
		if err != nil || !resp.GetAdmitted() {
			t.Fatalf("[%s] pre-ingest %d failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, i, err)
		}
	}

	preRecords := testutil.PollKafkaRecords(ctx, t, p.Topic, inv06MixedPreCount)
	if len(preRecords) != inv06MixedPreCount {
		t.Fatalf("[%s] expected %d pre-records in Kafka, got %d",
			testutil.ErrCodeInv06ConsumerDoubleCount, inv06MixedPreCount, len(preRecords))
	}

	group := testutil.NextSyntheticID("grp-synth-inv06-mixed")
	processor := kafka.NewBatchProcessor(h.Repo, kafka.NewJSONCodec(), group, p.Topic)
	if err := processor.ProcessPartitionBatch(ctx, preRecords[0].Partition, preRecords); err != nil {
		t.Fatalf("[%s] pre-batch failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, err)
	}

	initialConsumed, err := h.Store.GetTotalConsumedUnits(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetTotalConsumedUnits failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, err)
	}
	expectedInitialConsumed := testutil.MicroUnit(inv06MixedPreCount) * inv06MixedUnits
	if initialConsumed != expectedInitialConsumed {
		t.Fatalf("[%s] setup failure: initial consumed %d != %d",
			testutil.ErrCodeInv06ConsumerDoubleCount, initialConsumed, expectedInitialConsumed)
	}

	for i := range inv06MixedNewCount {
		resp, ingErr := p.Server.Client.IngestUsage(ctx, newUsageRequest(
			fx,
			fmt.Sprintf("idem-synth-inv06-mixed-new-%02d", i),
			int64(inv06MixedUnits),
			now.Add(time.Duration(inv06MixedPreCount+i)*time.Millisecond),
		))
		if ingErr != nil || !resp.GetAdmitted() {
			t.Fatalf("[%s] new-ingest %d failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, i, ingErr)
		}
	}

	expectedTotalEvents := inv06MixedPreCount + inv06MixedNewCount
	allRecords := testutil.PollKafkaRecords(ctx, t, p.Topic, expectedTotalEvents)
	if len(allRecords) != expectedTotalEvents {
		t.Fatalf("[%s] expected %d mixed records in Kafka, got %d",
			testutil.ErrCodeInv06ConsumerDoubleCount, expectedTotalEvents, len(allRecords))
	}

	if mixErr := processor.ProcessPartitionBatch(ctx, allRecords[0].Partition, allRecords); mixErr != nil {
		t.Fatalf("[%s] mixed batch processing failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, mixErr)
	}

	totalEvents, err := h.Store.GetEventsForAccount(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetEventsForAccount failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, err)
	}
	if len(totalEvents) != expectedTotalEvents {
		t.Fatalf("[%s] expected %d total events in DB, got %d",
			testutil.ErrCodeInv06ConsumerDoubleCount, expectedTotalEvents, len(totalEvents))
	}

	finalConsumed, err := h.Store.GetTotalConsumedUnits(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetTotalConsumedUnits failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, err)
	}
	expectedFinalConsumed := testutil.MicroUnit(expectedTotalEvents) * inv06MixedUnits
	if finalConsumed != expectedFinalConsumed {
		t.Fatalf("[%s] final consumed units mismatch: expected %d, got %d",
			testutil.ErrCodeInv06ConsumerDoubleCount, expectedFinalConsumed, finalConsumed)
	}
}

func TestInvariant_INV06_ConcurrentConsumersRedeliveryRace(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv06-03",
		AccountID:  "acct-synth-inv06-03",
		MeterID:    "meter-synth-inv06-03",
		QuotaLimit: inv06QuotaOneMillion,
	})

	topic, producer := testutil.NewLiveProducer(t, "inv06-race")
	now := time.Now().UTC().Add(-time.Minute)
	for i := range inv06RaceEventCount {
		ev := new(domain.UsageEvent{
			EventID:        uuid.NewV7().String(),
			TenantID:       fx.TenantUUID,
			AccountID:      fx.AccountID,
			MeterID:        fx.MeterID,
			Amount:         int64(inv06RaceUnits),
			IdempotencyKey: fmt.Sprintf("idem-synth-inv06-race-%d", i),
			EventTime:      now.Add(time.Duration(i) * time.Millisecond),
			ArrivalTime:    now,
			Status:         domain.UsageEventStatusAccepted,
			CreatedAt:      now,
		})
		if pErr := producer.ProduceUsageEvent(ctx, ev); pErr != nil {
			t.Fatalf("[%s] ProduceUsageEvent %d failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, i, pErr)
		}
	}

	records := testutil.PollKafkaRecords(ctx, t, topic, inv06RaceEventCount)
	if len(records) != inv06RaceEventCount {
		t.Fatalf("[%s] expected %d Kafka records, got %d",
			testutil.ErrCodeInv06ConsumerDoubleCount, inv06RaceEventCount, len(records))
	}

	var successCount atomic.Int32
	testutil.RunConcurrent(inv06RaceWorkers, func(workerIdx int) {
		group := fmt.Sprintf("grp-synth-inv06-race-%d", workerIdx)
		proc := kafka.NewBatchProcessor(h.Repo, kafka.NewJSONCodec(), group, topic)
		if err := proc.ProcessPartitionBatch(ctx, records[0].Partition, records); err == nil {
			successCount.Add(1)
		}
	})
	if successCount.Load() == 0 {
		t.Fatalf("[%s] expected at least 1 concurrent consumer batch to succeed", testutil.ErrCodeInv06ConsumerDoubleCount)
	}

	events, err := h.Store.GetEventsForAccount(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetEventsForAccount failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, err)
	}
	if len(events) != inv06RaceEventCount {
		t.Fatalf("[%s] expected exactly %d DB events across concurrent consumers, got %d",
			testutil.ErrCodeInv06ConsumerDoubleCount, inv06RaceEventCount, len(events))
	}

	expectedTotal := testutil.MicroUnit(inv06RaceEventCount) * inv06RaceUnits
	totalConsumed, err := h.Store.GetTotalConsumedUnits(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetTotalConsumedUnits failed: %v", testutil.ErrCodeInv06ConsumerDoubleCount, err)
	}
	if totalConsumed != expectedTotal {
		t.Fatalf("[%s] concurrent redelivery double count: expected %d, got %d",
			testutil.ErrCodeInv06ConsumerDoubleCount, expectedTotal, totalConsumed)
	}

	_ = kgo.Record{}
}
