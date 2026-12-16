//go:build integration

package invariants

import (
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	inv02QuotaHundred          = testutil.MicroUnit(100)
	inv02QuotaOverflow         = testutil.MicroUnit(50_000)
	inv02ExhaustionRequests    = 15
	inv02ExhaustionStepUnits   = testutil.MicroUnit(10)
	inv02ExpectedAdmitted      = 10
	inv02ExpectedRejected      = 5
	inv02ExpectedRejectedUnits = testutil.MicroUnit(50)
	inv02PartialStep1Units     = testutil.MicroUnit(90)
	inv02PartialStep2Units     = testutil.MicroUnit(15)
	inv02PartialStep3Units     = testutil.MicroUnit(10)
	inv02PartialStep4Units     = testutil.MicroUnit(1)
	inv02PartialRemAfterStep1  = testutil.MicroUnit(10)
	inv02ConcurrentWorkers     = 200
	inv02ConcurrentExpected    = 100
)

func TestInvariant_INV02_QuotaExhaustionAndRejection(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv02-01",
		AccountID:  "acct-synth-inv02-01",
		MeterID:    "meter-synth-inv02-01",
		QuotaLimit: inv02QuotaHundred,
	})
	p, _, _ := startProdPipelineWithConsumer(ctx, t, h, "inv02-exhaust")

	var admittedUnits, rejectedUnits testutil.MicroUnit
	var admittedCount, rejectedCount int
	now := time.Now().UTC().Add(-time.Minute)

	for i := range inv02ExhaustionRequests {
		resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(
			fx,
			fmt.Sprintf("idem-synth-inv02-quota-%d", i),
			int64(inv02ExhaustionStepUnits),
			now.Add(time.Duration(i)*time.Second),
		))
		if err != nil {
			if status.Code(err) != codes.ResourceExhausted {
				t.Fatalf("[%s] expected ResourceExhausted on quota rejection, got %v",
					testutil.ErrCodeInv02OverAdmit, err)
			}
			rejectedCount++
			rejectedUnits += inv02ExhaustionStepUnits
			continue
		}
		if !resp.GetAdmitted() {
			t.Fatalf("[%s] unexpected non-admitted nil-error response: %+v", testutil.ErrCodeInv02OverAdmit, resp)
		}
		admittedCount++
		admittedUnits += inv02ExhaustionStepUnits
		if resp.GetRemainingQuota() < 0 {
			t.Fatalf("[%s] remaining units dropped below zero: %d",
				testutil.ErrCodeInv02OverAdmit, resp.GetRemainingQuota())
		}
	}

	if admittedUnits != fx.QuotaLimit {
		t.Fatalf("[%s] expected admitted units %d, got %d",
			testutil.ErrCodeInv02OverAdmit, fx.QuotaLimit, admittedUnits)
	}
	if rejectedUnits != inv02ExpectedRejectedUnits {
		t.Fatalf("[%s] expected rejected units %d, got %d",
			testutil.ErrCodeInv02OverAdmit, inv02ExpectedRejectedUnits, rejectedUnits)
	}
	assertAdmissionCountsAndDrain(
		ctx, t, h, fx, testutil.ErrCodeInv02OverAdmit,
		admittedCount, inv02ExpectedAdmitted,
		rejectedCount, inv02ExpectedRejected,
		fx.QuotaLimit,
	)
}

func TestInvariant_INV02_AllOrNothingGatingNoPartialAllocation(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv02-02",
		AccountID:  "acct-synth-inv02-02",
		MeterID:    "meter-synth-inv02-02",
		QuotaLimit: inv02QuotaHundred,
	})
	p := startProdPipeline(t, h, "inv02-partial")
	now := time.Now().UTC().Add(-time.Minute)

	resp1, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, "idem-synth-inv02-step-1", int64(inv02PartialStep1Units), now))
	if err != nil || !resp1.GetAdmitted() {
		t.Fatalf("[%s] step 1 failed: %v", testutil.ErrCodeInv02OverAdmit, err)
	}
	if resp1.GetRemainingQuota() != int64(inv02PartialRemAfterStep1) {
		t.Fatalf("[%s] step 1 remaining units mismatch: expected %d, got %d",
			testutil.ErrCodeInv02OverAdmit, inv02PartialRemAfterStep1, resp1.GetRemainingQuota())
	}

	resp2, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, "idem-synth-inv02-step-2", int64(inv02PartialStep2Units), now.Add(time.Second)))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("[%s] step 2 expected ResourceExhausted, got resp=%+v err=%v", testutil.ErrCodeInv02OverAdmit, resp2, err)
	}

	resp3, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, "idem-synth-inv02-step-3", int64(inv02PartialStep3Units), now.Add(2*time.Second)))
	if err != nil || !resp3.GetAdmitted() {
		t.Fatalf("[%s] step 3 failed to admit exact remaining (all-or-nothing check): %v", testutil.ErrCodeInv02OverAdmit, err)
	}
	if resp3.GetRemainingQuota() != 0 {
		t.Fatalf("[%s] step 3 remaining units expected 0, got %d", testutil.ErrCodeInv02OverAdmit, resp3.GetRemainingQuota())
	}

	resp4, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, "idem-synth-inv02-step-4", int64(inv02PartialStep4Units), now.Add(3*time.Second)))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("[%s] step 4 expected ResourceExhausted when remaining was 0, got resp=%+v err=%v",
			testutil.ErrCodeInv02OverAdmit, resp4, err)
	}
}

func TestInvariant_INV02_ConcurrentDepletionNonNegative(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv02-03",
		AccountID:  "acct-synth-inv02-03",
		MeterID:    "meter-synth-inv02-03",
		QuotaLimit: inv02QuotaHundred,
	})
	p, _, _ := startProdPipelineWithConsumer(ctx, t, h, "inv02-conc")
	now := time.Now().UTC().Add(-time.Minute)

	var admittedCount, rejectedCount atomic.Int32
	testutil.RunConcurrent(inv02ConcurrentWorkers, func(i int) {
		resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, fmt.Sprintf("idem-synth-inv02-conc-%d", i), 1, now))
		if err == nil && resp != nil && resp.GetAdmitted() {
			admittedCount.Add(1)
			return
		}
		if status.Code(err) == codes.ResourceExhausted {
			rejectedCount.Add(1)
			return
		}
		t.Errorf("[%s] worker %d unexpected error: %v", testutil.ErrCodeInv02OverAdmit, i, err)
	})

	assertAdmissionCountsAndDrain(
		ctx, t, h, fx, testutil.ErrCodeInv02OverAdmit,
		int(admittedCount.Load()), inv02ConcurrentExpected,
		int(rejectedCount.Load()), inv02ConcurrentWorkers-inv02ConcurrentExpected,
		fx.QuotaLimit,
	)
}

func TestInvariant_INV02_SafeOverflowRejection(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv02-04",
		AccountID:  "acct-synth-inv02-04",
		MeterID:    "meter-synth-inv02-04",
		QuotaLimit: inv02QuotaOverflow,
	})
	p := startProdPipeline(t, h, "inv02-overflow")

	resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, "idem-synth-inv02-overflow", math.MaxInt64, time.Now().UTC().Add(-time.Minute)))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("[%s] expected ResourceExhausted on overflow rejection, got resp=%+v err=%v",
			testutil.ErrCodeInv02OverAdmit, resp, err)
	}

	consumed, qErr := h.Store.GetTotalConsumedUnits(ctx, fx.TenantID, fx.AccountID)
	if qErr != nil {
		t.Fatalf("[%s] GetTotalConsumedUnits failed: %v", testutil.ErrCodeInv02OverAdmit, qErr)
	}
	if consumed != 0 {
		t.Fatalf("[%s] unexpected consumption after overflow rejection: %d", testutil.ErrCodeInv02OverAdmit, consumed)
	}
}
