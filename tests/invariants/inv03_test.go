//go:build integration

package invariants

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/domain"
	grpcservice "github.com/flexer2006/lateledger/internal/grpc"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	inv03QuotaLimit    = testutil.MicroUnit(500_000)
	inv03SyncUnits     = testutil.MicroUnit(42_000)
	inv03CrashUnits    = testutil.MicroUnit(60_000)
	inv03RecoveryUnits = testutil.MicroUnit(35_000)
)

var errInv03SimulatedKafkaCrash = errors.New("simulated kafka broker crash before ACK")

type toggleableFailureProducer struct {
	inner     grpcservice.UsageEventProducer
	failEvery atomic.Bool
	failOnce  atomic.Bool
}

var _ grpcservice.UsageEventProducer = (*toggleableFailureProducer)(nil)

func (p *toggleableFailureProducer) ProduceUsageEvent(ctx context.Context, event *domain.UsageEvent) error {
	if p.failEvery.Load() || p.failOnce.CompareAndSwap(true, false) {
		return errInv03SimulatedKafkaCrash
	}
	return p.inner.ProduceUsageEvent(ctx, event)
}

func TestInvariant_INV03_SyncKafkaPublishBeforeAck(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv03-01",
		AccountID:  "acct-synth-inv03-01",
		MeterID:    "meter-synth-inv03-01",
		QuotaLimit: inv03QuotaLimit,
	})
	p := startProdPipeline(t, h, "inv03-sync")

	const idempotencyKey = "idem-synth-inv03-durable-ok"
	traceParent := testutil.GenerateTraceParent()
	reqCtx := metadata.AppendToOutgoingContext(ctx, testutil.TraceParentHeader, traceParent)

	resp, err := p.Server.Client.IngestUsage(reqCtx, newUsageRequest(fx, idempotencyKey, int64(inv03SyncUnits), time.Now().UTC().Add(-time.Minute)))
	if err != nil {
		t.Fatalf("[%s] unexpected ingest error: %v", testutil.ErrCodeInv03UndurableAck, err)
	}
	if !resp.GetAdmitted() || resp.GetStatus() != ingestv1.IngestStatus_INGEST_STATUS_ADMITTED {
		t.Fatalf("[%s] expected ADMITTED response, got: %+v", testutil.ErrCodeInv03UndurableAck, resp)
	}

	records := testutil.PollKafkaRecords(ctx, t, p.Topic, 1)
	if len(records) == 0 {
		t.Fatalf("[%s] CRITICAL: Client received OK acknowledgment, but 0 messages in Kafka WAL!",
			testutil.ErrCodeInv03UndurableAck)
	}

	found := false
	for _, rec := range records {
		var ev domain.UsageEvent
		if unmarshalErr := jsonv2.Unmarshal(rec.Value, &ev); unmarshalErr != nil {
			t.Fatalf("[%s] failed decoding Kafka WAL event: %v", testutil.ErrCodeInv03UndurableAck, unmarshalErr)
		}
		var headerTrace string
		for _, hdr := range rec.Headers {
			if hdr.Key == testutil.TraceParentHeader {
				headerTrace = string(hdr.Value)
			}
		}
		if ev.IdempotencyKey == idempotencyKey && headerTrace != "" {
			found = true
			if ev.Amount != int64(inv03SyncUnits) {
				t.Fatalf("[%s] units in Kafka WAL mismatch: expected %d, got %d",
					testutil.ErrCodeInv03UndurableAck, inv03SyncUnits, ev.Amount)
			}
			break
		}
	}
	if !found {
		t.Fatalf("[%s] published event not found in Kafka WAL for idempotency key %s",
			testutil.ErrCodeInv03UndurableAck, idempotencyKey)
	}
}

func TestInvariant_INV03_IngestCrashBeforeKafkaAckZeroPhantomUsage(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv03-02",
		AccountID:  "acct-synth-inv03-02",
		MeterID:    "meter-synth-inv03-02",
		QuotaLimit: inv03QuotaLimit,
	})
	topic, baseProd := testutil.NewLiveProducer(t, "inv03-crash")
	prod := new(toggleableFailureProducer{inner: baseProd})
	prod.failEvery.Store(true)
	p := startProdPipelineWithEngine(t, h, "", h.Admission, prod)

	const idempotencyKey = "idem-synth-inv03-crash-before-wal"
	resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, idempotencyKey, int64(inv03CrashUnits), time.Now().UTC().Add(-time.Minute)))
	if status.Code(err) != codes.Unavailable || resp != nil {
		t.Fatalf("[%s] expected Unavailable error on Kafka publish crash, got resp=%+v err=%v",
			testutil.ErrCodeInv03UndurableAck, resp, err)
	}

	records := testutil.PollKafkaRecords(ctx, t, topic, 0)
	if len(records) != 0 {
		t.Fatalf("[%s] found %d phantom messages in Kafka WAL for crashed request",
			testutil.ErrCodeInv03UndurableAck, len(records))
	}

	dbEvents, err := h.Store.GetEventsForAccount(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetEventsForAccount failed: %v", testutil.ErrCodeInv03UndurableAck, err)
	}
	if len(dbEvents) != 0 {
		t.Fatalf("[%s] found %d phantom DB rows in PostgreSQL ledger for crashed request",
			testutil.ErrCodeInv03UndurableAck, len(dbEvents))
	}

	consumed, err := h.Store.GetTotalConsumedUnits(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetTotalConsumedUnits failed: %v", testutil.ErrCodeInv03UndurableAck, err)
	}
	if consumed != 0 {
		t.Fatalf("[%s] phantom usage billed in PostgreSQL: expected 0, got %d",
			testutil.ErrCodeInv03UndurableAck, consumed)
	}
}

func TestInvariant_INV03_ClientRetryAfterCrashRecoversDeterministically(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv03-03",
		AccountID:  "acct-synth-inv03-03",
		MeterID:    "meter-synth-inv03-03",
		QuotaLimit: inv03QuotaLimit,
	})
	topic, baseProd := testutil.NewLiveProducer(t, "inv03-retry")
	prod := new(toggleableFailureProducer{inner: baseProd})
	prod.failOnce.Store(true)
	p := startProdPipelineWithEngine(t, h, "", h.Admission, prod)
	testutil.StartLiveConsumer(ctx, t, h.Repo, topic, "", kafka.ConsumerConfig{})

	req := newUsageRequest(fx, "idem-synth-inv03-retry-after-crash", int64(inv03RecoveryUnits), time.Now().UTC().Add(-time.Minute))

	if _, err := p.Server.Client.IngestUsage(ctx, req); status.Code(err) != codes.Unavailable {
		t.Fatalf("[%s] expected Unavailable on crashed ingest attempt 1, got %v", testutil.ErrCodeInv03UndurableAck, err)
	}

	resp2, err := p.Server.Client.IngestUsage(ctx, req)
	if err != nil || !resp2.GetAdmitted() {
		t.Fatalf("[%s] retry attempt failed: %v", testutil.ErrCodeInv03UndurableAck, err)
	}

	waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv03UndurableAck, 1, inv03RecoveryUnits)
}
