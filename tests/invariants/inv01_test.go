//go:build integration

package invariants

import (
	"testing"
	"time"

	"google.golang.org/grpc/metadata"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	inv01QuotaOneMillion    = testutil.MicroUnit(1_000_000)
	inv01QuotaHalfMillion   = testutil.MicroUnit(500_000)
	inv01ConcurrentUnits    = testutil.MicroUnit(50_000)
	inv01SequentialUnits    = testutil.MicroUnit(75_000)
	inv01DistinctUnitsA     = testutil.MicroUnit(30_000)
	inv01DistinctUnitsB     = testutil.MicroUnit(20_000)
	inv01ConcurrencyWorkers = 100
)

func TestInvariant_INV01_ConcurrentIngestIdempotency(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv01-01",
		AccountID:  "acct-synth-inv01-01",
		MeterID:    "meter-synth-inv01-01",
		QuotaLimit: inv01QuotaOneMillion,
	})
	p, _, _ := startProdPipelineWithConsumer(ctx, t, h, "inv01-conc")

	const idempotencyKey = "idem-synth-inv01-concurrent-100"
	eventTime := time.Now().UTC().Add(-time.Minute)

	responses := make([]*ingestv1.IngestUsageResponse, inv01ConcurrencyWorkers)
	errorsList := make([]error, inv01ConcurrencyWorkers)

	testutil.RunConcurrent(inv01ConcurrencyWorkers, func(i int) {
		reqCtx := metadata.AppendToOutgoingContext(ctx, testutil.TraceParentHeader, testutil.GenerateTraceParent())
		resp, err := p.Server.Client.IngestUsage(reqCtx, newUsageRequest(fx, idempotencyKey, int64(inv01ConcurrentUnits), eventTime))
		responses[i] = resp
		errorsList[i] = err
	})

	var canonicalTxID string
	for i := range inv01ConcurrencyWorkers {
		if errorsList[i] != nil {
			t.Fatalf("[%s] request %d failed with error: %v", testutil.ErrCodeInv01DupCharge, i, errorsList[i])
		}
		if responses[i] == nil || !responses[i].GetAdmitted() || responses[i].GetStatus() != ingestv1.IngestStatus_INGEST_STATUS_ADMITTED {
			t.Fatalf("[%s] request %d was not admitted: %+v", testutil.ErrCodeInv01DupCharge, i, responses[i])
		}
		if canonicalTxID == "" {
			canonicalTxID = responses[i].GetTransactionId()
		} else if responses[i].GetTransactionId() != canonicalTxID {
			t.Fatalf("[%s] request %d returned divergent TransactionId %s != %s",
				testutil.ErrCodeInv01DupCharge, i, responses[i].GetTransactionId(), canonicalTxID)
		}
	}

	waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv01DupCharge, 1, inv01ConcurrentUnits)

	qb, err := h.Repo.GetQuotaBalance(ctx, fx.TenantUUID, fx.AccountID, fx.MeterID)
	if err != nil {
		t.Fatalf("[%s] GetQuotaBalance failed: %v", testutil.ErrCodeInv01DupCharge, err)
	}
	if qb.ConsumedAmount != int64(inv01ConcurrentUnits) {
		t.Fatalf("[%s] quota_balances consumed_amount mismatch: expected %d, got %d",
			testutil.ErrCodeInv01DupCharge, inv01ConcurrentUnits, qb.ConsumedAmount)
	}
}

func TestInvariant_INV01_SequentialDuplicateReplay(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv01-02",
		AccountID:  "acct-synth-inv01-02",
		MeterID:    "meter-synth-inv01-02",
		QuotaLimit: inv01QuotaHalfMillion,
	})
	p, _, _ := startProdPipelineWithConsumer(ctx, t, h, "inv01-seq")

	req := newUsageRequest(fx, "idem-synth-inv01-seq-001", int64(inv01SequentialUnits), time.Now().UTC().Add(-time.Minute))

	resp1, err := p.Server.Client.IngestUsage(ctx, req)
	if err != nil || !resp1.GetAdmitted() {
		t.Fatalf("[%s] initial ingest failed: %v", testutil.ErrCodeInv01DupCharge, err)
	}

	waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv01DupCharge, 1, inv01SequentialUnits)

	resp2, err := p.Server.Client.IngestUsage(ctx, req)
	if err != nil || !resp2.GetAdmitted() {
		t.Fatalf("[%s] duplicate submission failed: %v", testutil.ErrCodeInv01DupCharge, err)
	}
	if resp2.GetTransactionId() != resp1.GetTransactionId() {
		t.Fatalf("[%s] replay TransactionId mismatch: %s != %s",
			testutil.ErrCodeInv01DupCharge, resp2.GetTransactionId(), resp1.GetTransactionId())
	}

	waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv01DupCharge, 1, inv01SequentialUnits)
}

func TestInvariant_INV01_DistinctIdempotencyKeysConsumeIndependently(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv01-03",
		AccountID:  "acct-synth-inv01-03",
		MeterID:    "meter-synth-inv01-03",
		QuotaLimit: inv01QuotaHalfMillion,
	})
	p, _, _ := startProdPipelineWithConsumer(ctx, t, h, "inv01-distinct")

	now := time.Now().UTC().Add(-time.Minute)
	respA, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, "idem-synth-inv01-distinct-a", int64(inv01DistinctUnitsA), now))
	if err != nil || !respA.GetAdmitted() {
		t.Fatalf("[%s] ingest A failed: %v", testutil.ErrCodeInv01DupCharge, err)
	}

	respB, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, "idem-synth-inv01-distinct-b", int64(inv01DistinctUnitsB), now.Add(time.Second)))
	if err != nil || !respB.GetAdmitted() {
		t.Fatalf("[%s] ingest B failed: %v", testutil.ErrCodeInv01DupCharge, err)
	}

	waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv01DupCharge, 2, inv01DistinctUnitsA+inv01DistinctUnitsB)
}
