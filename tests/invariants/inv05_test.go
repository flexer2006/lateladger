//go:build integration

package invariants

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	inv05QuotaFiveHundred      = testutil.MicroUnit(500)
	inv05QuotaThousand         = testutil.MicroUnit(1000)
	inv05QuotaSixty            = testutil.MicroUnit(60)
	inv05OutageRequests        = 10
	inv05OutageUnits           = testutil.MicroUnit(20)
	inv05EpochSteps            = 10
	inv05EpochStepUnits        = testutil.MicroUnit(10)
	inv05InitialEpoch          = int64(1)
	inv05ConcurrencyWorkers    = 100
	inv05ExpectedAdmitted      = 60
	inv05ExpectedRejected      = 40
	inv05FailureThreshold      = 3
	inv05SuccessThreshold      = 2
	inv05RecoveryProbes        = 2
	inv05ResetTimeout          = 100 * time.Millisecond
	inv05RecoveryAdvanceWindow = 110 * time.Millisecond
	inv05EngineTimeout         = 500 * time.Millisecond
)

func newInv05Pipeline(
	t *testing.T,
	h *testutil.TestHarness,
	prefix string,
	nowFn func() time.Time,
) (*prodPipeline, *admission.CircuitBreaker) {
	t.Helper()

	cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
		FailureThreshold: inv05FailureThreshold,
		SuccessThreshold: inv05SuccessThreshold,
		ResetTimeout:     inv05ResetTimeout,
		NowFunc:          nowFn,
	})
	engine := admission.NewEngine(h.Redis, h.Repo, cb, admission.EngineConfig{
		Timeout: inv05EngineTimeout,
		NowFunc: nowFn,
	})
	return startProdPipelineWithEngine(t, h, prefix, engine, nil), cb
}

func TestInvariant_INV05_RedisOutageTripsCircuitBreakerToPostgresFallback(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv05-01",
		AccountID:  "acct-synth-inv05-01",
		MeterID:    "meter-synth-inv05-01",
		QuotaLimit: inv05QuotaFiveHundred,
	})
	p, cb := newInv05Pipeline(t, h, "inv05-outage", nil)
	now := time.Now().UTC().Add(-time.Minute)

	h.Redis.SetAvailable(false)

	for i := range inv05OutageRequests {
		resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(
			fx,
			fmt.Sprintf("idem-synth-inv05-outage-%d", i),
			int64(inv05OutageUnits),
			now.Add(time.Duration(i)*time.Second),
		))
		if err != nil {
			t.Fatalf("[%s] request returned unhandled error during Redis outage: %v (expected graceful fallback)",
				testutil.ErrCodeInv05DegradeCascade500, err)
		}
		if !resp.GetAdmitted() {
			t.Fatalf("[%s] request was unexpectedly rejected while quota remained: %+v",
				testutil.ErrCodeInv05DegradeCascade500, resp)
		}
	}

	if cbState := cb.State(); cbState != admission.StateOpen {
		t.Fatalf("[%s] expected circuit breaker in StateOpen (%v), got %v",
			testutil.ErrCodeInv05DegradeCascade500, admission.StateOpen, cbState)
	}
}

func TestInvariant_INV05_MonotonicAdmissionEpochIncrementOnFallback(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv05-02",
		AccountID:  "acct-synth-inv05-02",
		MeterID:    "meter-synth-inv05-02",
		QuotaLimit: inv05QuotaThousand,
	})
	p, _ := newInv05Pipeline(t, h, "inv05-epoch", nil)
	now := time.Now().UTC().Add(-time.Minute)

	h.Redis.SetAvailable(false)

	previousEpoch := inv05InitialEpoch
	for i := range inv05EpochSteps {
		resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(
			fx,
			fmt.Sprintf("idem-synth-inv05-epoch-%d", i),
			int64(inv05EpochStepUnits),
			now.Add(time.Duration(i)*time.Second),
		))
		if err != nil || !resp.GetAdmitted() {
			t.Fatalf("[%s] fallback ingest step %d failed: %v", testutil.ErrCodeInv05DegradeCascade500, i, err)
		}
		if resp.GetCurrentEpoch() <= previousEpoch {
			t.Fatalf("[%s] non-monotonic epoch progression: previous %d, current %d",
				testutil.ErrCodeInv05DegradeCascade500, previousEpoch, resp.GetCurrentEpoch())
		}
		previousEpoch = resp.GetCurrentEpoch()
	}

	acc, exists, err := h.Store.GetAccount(ctx, fx.TenantID, fx.AccountID)
	if err != nil || !exists {
		t.Fatalf("[%s] account not found: %v", testutil.ErrCodeInv05DegradeCascade500, err)
	}
	expectedEpoch := inv05InitialEpoch + inv05EpochSteps
	if acc.AdmissionEpoch != expectedEpoch {
		t.Fatalf("[%s] PostgreSQL final admission epoch mismatch: expected %d, got %d",
			testutil.ErrCodeInv05DegradeCascade500, expectedEpoch, acc.AdmissionEpoch)
	}
}

func TestInvariant_INV05_HighConcurrencyDegradationZero500Errors(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv05-03",
		AccountID:  "acct-synth-inv05-03",
		MeterID:    "meter-synth-inv05-03",
		QuotaLimit: inv05QuotaSixty,
	})
	p, _ := newInv05Pipeline(t, h, "inv05-conc", nil)
	testutil.StartLiveConsumer(ctx, t, h.Repo, p.Topic, "", kafka.ConsumerConfig{})
	now := time.Now().UTC().Add(-time.Minute)

	h.Redis.SetAvailable(false)

	var admittedCount, rejectedCount, internalCount atomic.Int32
	testutil.RunConcurrent(inv05ConcurrencyWorkers, func(i int) {
		resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, fmt.Sprintf("idem-synth-inv05-conc-%d", i), 1, now))
		if err == nil && resp != nil && resp.GetAdmitted() {
			admittedCount.Add(1)
			return
		}
		if status.Code(err) == codes.ResourceExhausted {
			rejectedCount.Add(1)
			return
		}
		internalCount.Add(1)
		t.Errorf("[%s] worker %d unexpected error (code=%v): %v",
			testutil.ErrCodeInv05DegradeCascade500, i, status.Code(err), err)
	})

	if internalCount.Load() != 0 {
		t.Fatalf("[%s] CRITICAL: %d requests failed with non-429 errors",
			testutil.ErrCodeInv05DegradeCascade500, internalCount.Load())
	}
	assertAdmissionCountsAndDrain(
		ctx, t, h, fx, testutil.ErrCodeInv05DegradeCascade500,
		int(admittedCount.Load()), inv05ExpectedAdmitted,
		int(rejectedCount.Load()), inv05ExpectedRejected,
		fx.QuotaLimit,
	)
}

func TestInvariant_INV05_RecoveryAndHalfOpenStateTransition(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccount(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv05-04",
		AccountID:  "acct-synth-inv05-04",
		MeterID:    "meter-synth-inv05-04",
		QuotaLimit: inv05QuotaFiveHundred,
	})

	var virtualClockNs atomic.Int64
	virtualClockNs.Store(time.Now().UTC().UnixNano())
	nowFn := func() time.Time {
		return time.Unix(0, virtualClockNs.Load())
	}

	p, cb := newInv05Pipeline(t, h, "inv05-recover", nowFn)
	now := time.Now().UTC().Add(-time.Minute)

	h.Redis.SetAvailable(false)
	for i := range inv05FailureThreshold {
		resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(
			fx,
			fmt.Sprintf("idem-synth-inv05-trip-%d", i),
			int64(inv05EpochStepUnits),
			now.Add(time.Duration(i)*time.Second),
		))
		if err != nil || !resp.GetAdmitted() {
			t.Fatalf("[%s] trip attempt %d failed: %v", testutil.ErrCodeInv05DegradeCascade500, i, err)
		}
	}
	if cb.State() != admission.StateOpen {
		t.Fatalf("[%s] expected circuit breaker in StateOpen, got %v", testutil.ErrCodeInv05DegradeCascade500, cb.State())
	}

	h.Redis.SetAvailable(true)
	virtualClockNs.Add(int64(inv05RecoveryAdvanceWindow))

	for i := range inv05RecoveryProbes {
		resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(
			fx,
			fmt.Sprintf("idem-synth-inv05-recovery-%d", i),
			int64(inv05EpochStepUnits),
			now.Add(time.Duration(inv05FailureThreshold+i)*time.Second),
		))
		if err != nil || !resp.GetAdmitted() {
			t.Fatalf("[%s] recovery probe %d failed: %v", testutil.ErrCodeInv05DegradeCascade500, i, err)
		}
	}

	if cb.State() != admission.StateClosed {
		t.Fatalf("[%s] expected circuit breaker to close after %d probes, got state %v",
			testutil.ErrCodeInv05DegradeCascade500, inv05SuccessThreshold, cb.State())
	}
}
