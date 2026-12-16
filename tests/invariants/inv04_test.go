//go:build integration

package invariants

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	inv04QuotaHundred      = testutil.MicroUnit(100)
	inv04QuotaThousand     = testutil.MicroUnit(1000)
	inv04Step1Units        = testutil.MicroUnit(40)
	inv04Step2Units        = testutil.MicroUnit(30)
	inv04Step3Units        = testutil.MicroUnit(40)
	inv04ExpectedMidTotal  = inv04Step1Units + inv04Step2Units
	inv04ChaosConcurrency  = 50
	inv04ChaosUnitsPerReq  = testutil.MicroUnit(20)
	inv04FlushSleep        = time.Millisecond
	inv04StalePriorRounds  = 9
	inv04StalePriorUnits   = testutil.MicroUnit(10)
	inv04StaleExpectedCons = testutil.MicroUnit(90)
	inv04StaleProbeUnits   = testutil.MicroUnit(20)
	inv04StaleEpoch        = int64(1)
)

func TestInvariant_INV04_FlushAllDuringIngestPreservesLedgerAndEpoch(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv04-01",
		AccountID:  "acct-synth-inv04-01",
		MeterID:    "meter-synth-inv04-01",
		QuotaLimit: inv04QuotaHundred,
	})
	p, _, _ := startProdPipelineWithConsumer(ctx, t, h, "inv04-flush")
	now := time.Now().UTC().Add(-time.Minute)

	resp1, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, "idem-synth-inv04-step-1", int64(inv04Step1Units), now))
	if err != nil || !resp1.GetAdmitted() {
		t.Fatalf("[%s] step 1 ingest failed: %v", testutil.ErrCodeInv04CacheAsAuthority, err)
	}

	waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv04CacheAsAuthority, 1, inv04Step1Units)

	if flushErr := h.Redis.FlushAll(ctx); flushErr != nil {
		t.Fatalf("[%s] Redis FlushAll failed: %v", testutil.ErrCodeInv04CacheAsAuthority, flushErr)
	}

	resp2, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, "idem-synth-inv04-step-2", int64(inv04Step2Units), now.Add(time.Second)))
	if err != nil || !resp2.GetAdmitted() {
		t.Fatalf("[%s] step 2 post-flush ingest failed: %v", testutil.ErrCodeInv04CacheAsAuthority, err)
	}

	waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv04CacheAsAuthority, 2, inv04ExpectedMidTotal)

	resp3, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, "idem-synth-inv04-step-3", int64(inv04Step3Units), now.Add(2*time.Second)))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("[%s] expected ResourceExhausted when %d/%d already consumed, got resp=%+v err=%v",
			testutil.ErrCodeInv04CacheAsAuthority, inv04ExpectedMidTotal, fx.QuotaLimit, resp3, err)
	}
}

func TestInvariant_INV04_ConcurrentFlushAllChaosUnderLoad(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv04-02",
		AccountID:  "acct-synth-inv04-02",
		MeterID:    "meter-synth-inv04-02",
		QuotaLimit: inv04QuotaThousand,
	})
	p, _, _ := startProdPipelineWithConsumer(ctx, t, h, "inv04-chaos")
	now := time.Now().UTC().Add(-time.Minute)

	stopFlusher := make(chan struct{})
	var flusherWg sync.WaitGroup
	flusherWg.Go(func() {
		ticker := time.NewTicker(inv04FlushSleep)
		defer ticker.Stop()
		for {
			_ = h.Redis.FlushAll(ctx)
			select {
			case <-stopFlusher:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	})

	var admittedCount atomic.Int32
	testutil.RunConcurrent(inv04ChaosConcurrency, func(i int) {
		resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(
			fx,
			fmt.Sprintf("idem-synth-inv04-chaos-%d", i),
			int64(inv04ChaosUnitsPerReq),
			now,
		))
		if err == nil && resp != nil && resp.GetAdmitted() {
			admittedCount.Add(1)
		}
	})

	close(stopFlusher)
	flusherWg.Wait()

	expectedCount := int(admittedCount.Load())
	expectedUnits := testutil.MicroUnit(expectedCount) * inv04ChaosUnitsPerReq
	waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv04CacheAsAuthority, expectedCount, expectedUnits)

	if expectedUnits > fx.QuotaLimit {
		t.Fatalf("[%s] CRITICAL: Final consumed %d exceeded quota limit %d during concurrent FLUSHALL chaos!",
			testutil.ErrCodeInv04CacheAsAuthority, expectedUnits, fx.QuotaLimit)
	}
}

func TestInvariant_INV04_StaleOldRedisKeyFencedByMonotonicEpoch(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv04-03",
		AccountID:  "acct-synth-inv04-03",
		MeterID:    "meter-synth-inv04-03",
		QuotaLimit: inv04QuotaHundred,
	})
	p := startProdPipeline(t, h, "inv04-stale")

	for i := range inv04StalePriorRounds {
		admitCtx := postgres.WithIdempotencyKey(ctx, fmt.Sprintf("idem-synth-inv04-prior-%d", i))
		res, err := h.Repo.PessimisticAdmit(admitCtx, fx.TenantUUID, fx.AccountID, fx.MeterID, int64(inv04StalePriorUnits))
		if err != nil || !res.Admitted {
			t.Fatalf("[%s] setup PessimisticAdmit %d failed: res=%+v err=%v", testutil.ErrCodeInv04CacheAsAuthority, i, res, err)
		}
	}

	pgAcc, ok, accErr := h.Store.GetAccount(ctx, fx.TenantID, fx.AccountID)
	if accErr != nil || !ok || pgAcc.AdmissionEpoch <= inv04StaleEpoch || pgAcc.ConsumedUnits != inv04StaleExpectedCons {
		t.Fatalf("[%s] setup failure: expected epoch > %d and consumed %d, got %+v err=%v",
			testutil.ErrCodeInv04CacheAsAuthority, inv04StaleEpoch, inv04StaleExpectedCons, pgAcc, accErr)
	}

	if err := h.Redis.RehydrateMeterLua(ctx, fx.TenantID, fx.AccountID, fx.MeterID, inv04StaleEpoch, fx.QuotaLimit, testutil.DefaultRehydrateTTL); err != nil {
		t.Fatalf("[%s] stale Redis seed failed: %v", testutil.ErrCodeInv04CacheAsAuthority, err)
	}

	resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, "idem-synth-inv04-probe-stale", int64(inv04StaleProbeUnits), time.Now().UTC().Add(-time.Minute)))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("[%s] CRITICAL: Expected ResourceExhausted against stale Redis partition (epoch fencing), got resp=%+v err=%v",
			testutil.ErrCodeInv04CacheAsAuthority, resp, err)
	}
}
