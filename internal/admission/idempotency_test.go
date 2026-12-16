package admission_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"

	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

func assertEqualDefault[T comparable](t *testing.T, name string, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("%s = %v, want %v", name, got, want)
	}
}

func TestEngine_DefaultTimeoutIsFiveMilliseconds(t *testing.T) {
	t.Parallel()

	assertEqualDefault(t, "DefaultEngineTimeout", admission.DefaultEngineTimeout, 5*time.Millisecond)
}

func TestRequestFingerprintAndIdemKey(t *testing.T) {
	t.Parallel()

	fp1 := admission.RequestFingerprint("acct-1", "meter-1", 100)
	fp2 := admission.RequestFingerprint("acct-1", "meter-1", 100)
	fpDiffMeter := admission.RequestFingerprint("acct-1", "meter-2", 100)
	fpDiffAmount := admission.RequestFingerprint("acct-1", "meter-1", 200)
	fpDiffSplit := admission.RequestFingerprint("acct-1:a", "b", 100)
	fpDiffSplit2 := admission.RequestFingerprint("acct-1", "a:b", 100)

	if fp1 == "" || fp1 != fp2 {
		t.Fatalf("expected deterministic non-empty fingerprint, got %q vs %q", fp1, fp2)
	}
	for _, other := range [...]string{fpDiffMeter, fpDiffAmount, fpDiffSplit, fpDiffSplit2} {
		if fp1 == other {
			t.Fatalf("fingerprint collision detected: %q == %q", fp1, other)
		}
	}
	if fpDiffSplit == fpDiffSplit2 {
		t.Fatalf("delimiter collision between split components: %q", fpDiffSplit)
	}

	tID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9100")
	k1 := admission.IdemKey(tID, "idem-key-1")
	k2 := admission.IdemKey(tID, "idem-key-1}:quota:m")
	if k1 == k2 {
		t.Fatalf("expected distinct IdemKey values, got %q", k1)
	}
}

func TestEngine_IdempotencyClaimFinalizeRelease_BehindBreaker(t *testing.T) {
	t.Parallel()

	tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9101")
	accountID := "acct-synth-idem-01"
	meterID := "meter-synth-01"
	idemKey := "idem-synth-001"
	fp := admission.RequestFingerprint(accountID, meterID, 50)

	f := newDefaultTestEngine(t)
	seedQuota(t, f.repo, quotaSeed{
		TenantID:  tenantID,
		AccountID: accountID,
		MeterID:   meterID,
		Allocated: 1000,
		Remaining: 1000,
		Epoch:     1,
	})

	claim1, err := f.engine.ClaimIdempotency(t.Context(), tenantID, accountID, meterID, idemKey, fp, 30*time.Second)
	if err != nil {
		t.Fatalf("ClaimIdempotency failed: %v", err)
	}
	if claim1.Status != admission.IdempotencyClaimed || claim1.Degraded || claim1.Record.Nonce == "" {
		t.Fatalf("unexpected claim1 result: %+v", claim1)
	}

	claimDup, err := f.engine.ClaimIdempotency(t.Context(), tenantID, accountID, meterID, idemKey, fp, 30*time.Second)
	if err != nil {
		t.Fatalf("ClaimIdempotency in-progress check failed: %v", err)
	}
	if claimDup.Status != admission.IdempotencyInProgress {
		t.Fatalf("expected IdempotencyInProgress, got %+v", claimDup)
	}

	wrongFp := admission.RequestFingerprint(accountID, meterID, 999)
	claimConflict, err := f.engine.ClaimIdempotency(t.Context(), tenantID, accountID, meterID, idemKey, wrongFp, 30*time.Second)
	if err != nil {
		t.Fatalf("ClaimIdempotency conflict check failed: %v", err)
	}
	if claimConflict.Status != admission.IdempotencyConflict {
		t.Fatalf("expected IdempotencyConflict, got %+v", claimConflict)
	}

	if relErr := f.engine.ReleaseIdempotency(t.Context(), tenantID, idemKey, "wrong-nonce"); relErr == nil {
		t.Fatal("expected ReleaseIdempotency with wrong nonce to fail")
	}

	if relErr := f.engine.ReleaseIdempotency(t.Context(), tenantID, idemKey, claim1.Record.Nonce); relErr != nil {
		t.Fatalf("ReleaseIdempotency with matching nonce failed: %v", relErr)
	}

	claim2, err := f.engine.ClaimIdempotency(t.Context(), tenantID, accountID, meterID, idemKey, fp, 30*time.Second)
	if err != nil {
		t.Fatalf("re-claim after release failed: %v", err)
	}
	if claim2.Status != admission.IdempotencyClaimed || claim2.Record.Nonce == "" {
		t.Fatalf("expected fresh claim after release, got %+v", claim2)
	}

	finalRec := admission.IdempotencyRecord{
		Fingerprint:  fp,
		EventID:      "018f2f45-81bc-7d43-98fe-89f5bc3a9999",
		Remaining:    950,
		Epoch:        1,
		Degraded:     false,
		WALPersisted: true,
	}
	if finErr := f.engine.FinalizeIdempotency(t.Context(), tenantID, idemKey, claim2.Record.Nonce, finalRec, 48*time.Hour); finErr != nil {
		t.Fatalf("FinalizeIdempotency failed: %v", finErr)
	}

	if relAfterFinErr := f.engine.ReleaseIdempotency(t.Context(), tenantID, idemKey, claim2.Record.Nonce); relAfterFinErr == nil {
		t.Fatal("expected ReleaseIdempotency on FINALIZED key to be rejected")
	}

	replay, err := f.engine.ClaimIdempotency(t.Context(), tenantID, accountID, meterID, idemKey, fp, 30*time.Second)
	if err != nil {
		t.Fatalf("replay ClaimIdempotency failed: %v", err)
	}
	if replay.Status != admission.IdempotencyFinalized || replay.Record.EventID != finalRec.EventID || replay.Record.Remaining != 950 || replay.Record.Epoch != 1 {
		t.Fatalf("unexpected finalized replay: %+v", replay)
	}
}

func TestEngine_IdempotencyRedisFailureTripsBreakerAndFallsBack(t *testing.T) {
	t.Parallel()

	tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9102")
	accountID := "acct-synth-idem-02"
	meterID := "meter-synth-01"
	fp := admission.RequestFingerprint(accountID, meterID, 50)

	f := newDefaultTestEngine(t)
	seedQuota(t, f.repo, quotaSeed{
		TenantID:  tenantID,
		AccountID: accountID,
		MeterID:   meterID,
		Allocated: 1000,
		Remaining: 1000,
		Epoch:     1,
	})
	f.rdb.setAvailable(false)

	for range testDefaultCBFailureThreshold {
		res, err := f.engine.ClaimIdempotency(t.Context(), tenantID, accountID, meterID, "idem-fail", fp, 30*time.Second)
		if err != nil {
			t.Fatalf("expected degraded fallback instead of error, got %v", err)
		}
		if !res.Degraded || res.Status != admission.IdempotencyClaimed {
			t.Fatalf("expected degraded claim fallback, got %+v", res)
		}
	}
	if got := f.cb.PeekState(); got != admission.StateOpen {
		t.Fatalf("expected breaker OPEN after Redis idempotency failures, got %s", got)
	}

	if err := f.engine.FinalizeIdempotency(t.Context(), tenantID, "idem-fail", "", admission.IdempotencyRecord{Fingerprint: fp}, time.Hour); err != nil {
		t.Fatalf("expected nil on degraded FinalizeIdempotency when breaker OPEN, got %v", err)
	}
	if err := f.engine.ReleaseIdempotency(t.Context(), tenantID, "idem-fail", "nonce-1"); err != nil {
		t.Fatalf("expected nil on degraded ReleaseIdempotency when breaker OPEN, got %v", err)
	}
}

func TestEngine_LookupDurableReplay_WALPersistedAndConflict(t *testing.T) {
	t.Parallel()

	tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9301")
	accountID := "acct-synth-durable"
	meterID := "meter-synth-01"
	fp := admission.RequestFingerprint(accountID, meterID, 75)

	f := newDefaultTestEngine(t)
	seedQuota(t, f.repo, quotaSeed{
		TenantID:  tenantID,
		AccountID: accountID,
		MeterID:   meterID,
		Allocated: 1000,
		Remaining: 925,
		Epoch:     3,
	})
	f.repo.setIdempotencyState(domain.IdempotencyState{
		TenantID:           tenantID,
		AccountID:          accountID,
		MeterID:            meterID,
		EventID:            "ev-wal-persisted",
		RequestFingerprint: fp,
		Amount:             75,
		Remaining:          925,
		CurrentEpoch:       3,
		WALPersisted:       true,
		HasCommittedRes:    true,
	}, "idem-wal")

	res, err := f.engine.LookupDurableReplay(t.Context(), tenantID, accountID, meterID, "idem-wal", fp)
	if err != nil {
		t.Fatalf("LookupDurableReplay failed: %v", err)
	}
	if res == nil || !res.Replay || !res.Admitted || res.EventID != "ev-wal-persisted" || res.Remaining != 925 || res.CurrentEpoch != 3 {
		t.Fatalf("unexpected WALPersisted replay result: %+v", res)
	}

	_, conflictErr := f.engine.LookupDurableReplay(t.Context(), tenantID, accountID, meterID, "idem-wal", admission.RequestFingerprint(accountID, meterID, 999))
	dErr, ok := errors.AsType[*domain.Error](conflictErr)
	if !ok || dErr.Code != domain.CodeDuplicateEvent {
		t.Fatalf("expected CodeDuplicateEvent on fingerprint conflict, got %v", conflictErr)
	}

	f.repo.setIdempotencyState(domain.IdempotencyState{
		TenantID:           tenantID,
		AccountID:          accountID,
		MeterID:            meterID,
		EventID:            "ev-orphaned-res",
		RequestFingerprint: fp,
		Amount:             75,
		Remaining:          925,
		CurrentEpoch:       3,
		WALPersisted:       false,
		HasCommittedRes:    true,
	}, "idem-orphan")
	f.rdb.setAvailable(false)
	f.cb.Trip()

	claimOrphan, err := f.engine.ClaimIdempotency(t.Context(), tenantID, accountID, meterID, "idem-orphan", fp, 30*time.Second)
	if err != nil {
		t.Fatalf("ClaimIdempotency orphan fallback failed: %v", err)
	}
	if claimOrphan.Status != admission.IdempotencyFinalized || claimOrphan.Record.WALPersisted || claimOrphan.Record.EventID != "ev-orphaned-res" {
		t.Fatalf("expected WALPersisted=false on orphaned COMMITTED reservation, got %+v", claimOrphan)
	}

	missRes, err := f.engine.LookupDurableReplay(t.Context(), tenantID, accountID, meterID, "idem-never-seen", fp)
	if err != nil || missRes != nil {
		t.Fatalf("expected (nil, nil) when LookupIdempotencyState returns ErrNotFound, got (%+v, %v)", missRes, err)
	}

	f.repo.setIdempotencyLookupErr(domain.NewError(domain.CodeNotFound, "not found"))
	codeNotFoundRes, err := f.engine.LookupDurableReplay(t.Context(), tenantID, accountID, meterID, "idem-never-seen", fp)
	if err != nil || codeNotFoundRes != nil {
		t.Fatalf("expected (nil, nil) when LookupIdempotencyState returns CodeNotFound, got (%+v, %v)", codeNotFoundRes, err)
	}

	f.repo.setIdempotencyLookupErr(nil)
	freshClaim, err := f.engine.ClaimIdempotency(t.Context(), tenantID, accountID, meterID, "idem-never-seen", fp, 30*time.Second)
	if err != nil || freshClaim.Status != admission.IdempotencyClaimed || !freshClaim.Degraded {
		t.Fatalf("expected degraded ClaimIdempotency to succeed for first-time event, got (%+v, %v)", freshClaim, err)
	}
}

func TestEngine_Wave2_QuotaTTLAndEpochCacheAndSingleflightAndBreakerMetric(t *testing.T) {
	t.Parallel()

	assertEqualDefault(t, "DefaultQuotaTTL", admission.DefaultQuotaTTL, 48*time.Hour)
	assertEqualDefault(t, "MaxEpochCacheEntries", admission.MaxEpochCacheEntries, 16384)
	assertEqualDefault(t, "DefaultEpochCacheTTL", admission.DefaultEpochCacheTTL, 2*time.Second)

	t.Run("rehydrate_singleflight_coalesces_concurrent_calls", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9302")
			f := newDefaultTestEngine(t)
			seedQuota(t, f.repo, quotaSeed{
				TenantID:  tenantID,
				AccountID: "acct-sf",
				MeterID:   "meter-sf",
				Allocated: 1000,
				Remaining: 1000,
				Epoch:     1,
			})

			var calls atomic.Int64
			entered := make(chan struct{})
			release := make(chan struct{})
			f.repo.setOnGetAccount(func() {
				if calls.Add(1) == 1 {
					close(entered)
				}
				<-release
			})

			const workers = 16
			var wg sync.WaitGroup
			errs := make(chan error, workers)
			for range workers {
				wg.Go(func() {
					errs <- f.engine.RehydrateQuota(t.Context(), tenantID, "acct-sf", "meter-sf")
				})
			}

			<-entered
			synctest.Wait()
			close(release)
			wg.Wait()
			close(errs)

			for err := range errs {
				if err != nil {
					t.Fatalf("RehydrateQuota failed: %v", err)
				}
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("expected singleflight to coalesce into 1 GetAccount call, got %d", got)
			}
		})
	})

	t.Run("breaker_open_emits_distinct_fallback_reason_and_recovery_resyncs", func(t *testing.T) {
		t.Parallel()
		now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		f := newTestEngine(t, admission.CircuitBreakerConfig{
			FailureThreshold: 1,
			SuccessThreshold: 1,
			ResetTimeout:     100 * time.Millisecond,
			NowFunc:          func() time.Time { return now },
		}, admission.EngineConfig{Timeout: admission.DefaultEngineTimeout})
		reg := prometheus.NewRegistry()
		f.engine.SetMetrics(telemetry.NewMetrics(reg))

		tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9303")
		seedAndRehydrate(t, f, quotaSeed{
			TenantID:  tenantID,
			AccountID: "acct-recov",
			MeterID:   "meter-recov",
			Allocated: 1000,
			Remaining: 1000,
			Epoch:     1,
		})

		res1, err := f.engine.AdmitEvent(t.Context(), tenantID, "acct-recov", "meter-recov", 100)
		if err != nil || !res1.Admitted || res1.Degraded {
			t.Fatalf("initial redis admit failed: res=%+v err=%v", res1, err)
		}

		f.rdb.setAvailable(false)
		resDeg, err := f.engine.AdmitEvent(t.Context(), tenantID, "acct-recov", "meter-recov", 100)
		if err != nil || !resDeg.Admitted || !resDeg.Degraded {
			t.Fatalf("degraded admit failed: res=%+v err=%v", resDeg, err)
		}
		if f.cb.PeekState() != admission.StateOpen {
			t.Fatalf("expected breaker OPEN, got %s", f.cb.PeekState())
		}

		resOpen, err := f.engine.AdmitEvent(t.Context(), tenantID, "acct-recov", "meter-recov", 100)
		if err != nil || !resOpen.Admitted || !resOpen.Degraded {
			t.Fatalf("open breaker fallback failed: res=%+v err=%v", resOpen, err)
		}
		if got := gatherCounterByReason(t, reg, "lateledger_admission_fallback_total", telemetry.FallbackReasonDegraded); got != 1 {
			t.Fatalf("expected fallback reason=%q count=1, got %v", telemetry.FallbackReasonDegraded, got)
		}
		if got := gatherCounterByReason(t, reg, "lateledger_admission_fallback_total", telemetry.FallbackReasonBreakerOpen); got != 1 {
			t.Fatalf("expected fallback reason=%q count=1, got %v", telemetry.FallbackReasonBreakerOpen, got)
		}

		f.rdb.setEntry(admission.QuotaKey(tenantID, "acct-recov", "meter-recov"), mockRedisData{
			balance: 900,
			epoch:   1,
		})
		f.rdb.setAvailable(true)
		now = now.Add(150 * time.Millisecond)

		resRecov, err := f.engine.AdmitEvent(t.Context(), tenantID, "acct-recov", "meter-recov", 50)
		if err != nil || !resRecov.Admitted || resRecov.Degraded || resRecov.CurrentEpoch != 3 || resRecov.Remaining != 750 {
			t.Fatalf("expected recovered redis admission synced to epoch=3 remaining=750, got res=%+v err=%v", resRecov, err)
		}
	})

	t.Run("inactive_account_and_not_found_fail_fast_without_pessimistic_retry", func(t *testing.T) {
		t.Parallel()
		f := newDefaultTestEngine(t)
		tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9305")
		f.repo.setAccount(new(domain.Account{
			TenantID:       tenantID,
			AccountID:      "acct-suspended",
			Status:         domain.AccountStatusSuspended,
			AdmissionEpoch: 1,
		}))

		_, err := f.engine.AdmitEvent(t.Context(), tenantID, "acct-suspended", "meter-1", 10)
		if !errors.Is(err, postgres.ErrAccountInactive) {
			t.Fatalf("expected ErrAccountInactive, got %v", err)
		}
		if got := f.repo.getAdmitCalls(); got != 0 {
			t.Fatalf("expected 0 PessimisticAdmit calls on client error, got %d", got)
		}
		if got := f.cb.PeekState(); got != admission.StateClosed {
			t.Fatalf("expected breaker CLOSED on client error, got %s", got)
		}
	})

	t.Run("epoch_cache_ttl_expiration_triggers_rehydration", func(t *testing.T) {
		t.Parallel()
		now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		f := newTestEngine(t, admission.CircuitBreakerConfig{}, admission.EngineConfig{
			Timeout: admission.DefaultEngineTimeout,
			NowFunc: func() time.Time { return now },
		})

		tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9304")
		seedAndRehydrate(t, f, quotaSeed{
			TenantID:  tenantID,
			AccountID: "acct-ttl",
			MeterID:   "meter-ttl",
			Allocated: 1000,
			Remaining: 1000,
			Epoch:     1,
		})

		var calls atomic.Int64
		f.repo.setOnGetAccount(func() {
			calls.Add(1)
		})

		if _, err := f.engine.AdmitEvent(t.Context(), tenantID, "acct-ttl", "meter-ttl", 10); err != nil {
			t.Fatalf("AdmitEvent before TTL expiry failed: %v", err)
		}
		if calls.Load() != 0 {
			t.Fatalf("expected cached epoch hit without rehydration, got %d GetAccount calls", calls.Load())
		}

		now = now.Add(admission.DefaultEpochCacheTTL + time.Millisecond)
		if _, err := f.engine.AdmitEvent(t.Context(), tenantID, "acct-ttl", "meter-ttl", 10); err != nil {
			t.Fatalf("AdmitEvent after TTL expiry failed: %v", err)
		}
		if calls.Load() != 1 {
			t.Fatalf("expected 1 rehydration after 2s epoch cache TTL expiry, got %d", calls.Load())
		}
	})
}

func TestEngine_FinalizeAndReleaseFailureDoNotTripBreaker(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := newTestEngine(t, admission.CircuitBreakerConfig{
		FailureThreshold: 2,
		SuccessThreshold: 1,
		ResetTimeout:     50 * time.Millisecond,
		NowFunc:          func() time.Time { return now },
	}, admission.EngineConfig{Timeout: admission.DefaultEngineTimeout})

	tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9401")
	accountID := "acct-fin-no-trip"
	meterID := "meter-fin-no-trip"
	seedAndRehydrate(t, f, quotaSeed{
		TenantID:  tenantID,
		AccountID: accountID,
		MeterID:   meterID,
		Allocated: 1000,
		Remaining: 1000,
		Epoch:     1,
	})

	f.rdb.setEvalFinalizeFn(func(_ []string, _ ...any) (any, error) {
		return nil, context.DeadlineExceeded
	})

	fp := admission.RequestFingerprint(accountID, meterID, 10)
	for range 5 {
		if err := f.engine.FinalizeIdempotency(t.Context(), tenantID, "idem-fin", "nonce-1", admission.IdempotencyRecord{
			Fingerprint: fp,
			EventID:     "ev-1",
		}, time.Hour); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", err)
		}
	}
	if got := f.cb.PeekState(); got != admission.StateClosed {
		t.Fatalf("expected breaker CLOSED after FinalizeIdempotency failures, got %s", got)
	}

	f.cb.Trip()
	now = now.Add(60 * time.Millisecond)
	_ = f.cb.State()
	if got := f.cb.PeekState(); got != admission.StateHalfOpen {
		t.Fatalf("expected HALF_OPEN, got %s", got)
	}

	if err := f.engine.FinalizeIdempotency(t.Context(), tenantID, "idem-fin", "nonce-1", admission.IdempotencyRecord{
		Fingerprint: fp,
		EventID:     "ev-1",
	}, time.Hour); err != nil {
		t.Fatalf("expected nil in HALF_OPEN FinalizeIdempotency, got %v", err)
	}
	if err := f.engine.ReleaseIdempotency(t.Context(), tenantID, "idem-fin", "nonce-1"); err != nil {
		t.Fatalf("expected nil in HALF_OPEN ReleaseIdempotency, got %v", err)
	}

	res, err := f.engine.AdmitEvent(t.Context(), tenantID, accountID, meterID, 10)
	if err != nil || !res.Admitted || res.Degraded {
		t.Fatalf("expected AdmitEvent to use intact half-open probe slot, got res=%+v err=%v", res, err)
	}
}

func TestEngine_CallerCancelAndPoolTimeoutDoNotTripBreaker(t *testing.T) {
	t.Parallel()

	f := newDefaultTestEngine(t)
	tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9402")
	accountID := "acct-cancel-pool"
	meterID := "meter-cancel-pool"
	seedAndRehydrate(t, f, quotaSeed{
		TenantID:  tenantID,
		AccountID: accountID,
		MeterID:   meterID,
		Allocated: 1000,
		Remaining: 1000,
		Epoch:     1,
	})
	fp := admission.RequestFingerprint(accountID, meterID, 10)

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()

	for range 5 {
		if _, err := f.engine.AdmitEvent(canceledCtx, tenantID, accountID, meterID, 10); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled from AdmitEvent, got %v", err)
		}
		if _, err := f.engine.ClaimIdempotency(canceledCtx, tenantID, accountID, meterID, "idem-cancel", fp, time.Minute); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled from ClaimIdempotency, got %v", err)
		}
	}
	if got := f.cb.PeekState(); got != admission.StateClosed {
		t.Fatalf("expected breaker CLOSED after caller cancellations, got %s", got)
	}
	if got := f.repo.getAdmitCalls(); got != 0 {
		t.Fatalf("expected 0 PessimisticAdmit calls on canceled context, got %d", got)
	}

	f.rdb.setEvalClaimFn(func(_ []string, _ ...any) (any, error) {
		return nil, redis.ErrPoolTimeout
	})
	for range 5 {
		res, err := f.engine.ClaimIdempotency(t.Context(), tenantID, accountID, meterID, "idem-pool", fp, time.Minute)
		if err != nil || !res.Degraded {
			t.Fatalf("expected degraded claim fallback on ErrPoolTimeout, got res=%+v err=%v", res, err)
		}
	}
	if got := f.cb.PeekState(); got != admission.StateClosed {
		t.Fatalf("expected breaker CLOSED on local ErrPoolTimeout burst, got %s", got)
	}
}

func TestEngine_MissingQuotaBalance_AllowOverageBounded(t *testing.T) {
	t.Parallel()

	tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9410")

	t.Run("allow_overage_missing_balance_bounded_by_overage_limit", func(t *testing.T) {
		t.Parallel()
		f := newDefaultTestEngine(t)
		f.repo.setAccount(new(domain.Account{
			TenantID:       tenantID,
			AccountID:      "acct-missing-bal-ov",
			Name:           testAccountNameSynth,
			Currency:       testCurrencySynth,
			Status:         domain.AccountStatusActive,
			AdmissionEpoch: 1,
		}))
		f.repo.setMeter(tenantID, new(domain.Meter{
			TenantID:     tenantID,
			MeterID:      "meter-ov",
			AllowOverage: true,
			OverageLimit: -500,
		}))

		res1, err := f.engine.AdmitEvent(t.Context(), tenantID, "acct-missing-bal-ov", "meter-ov", 300)
		if err != nil || !res1.Admitted || res1.Degraded || res1.Remaining != -300 {
			t.Fatalf("expected overage admit remaining=-300, got res=%+v err=%v", res1, err)
		}

		res2, err := f.engine.AdmitEvent(t.Context(), tenantID, "acct-missing-bal-ov", "meter-ov", 300)
		if err != nil || res2.Admitted || res2.Reason != admission.ReasonQuotaExceeded || res2.Remaining != -300 {
			t.Fatalf("expected bounded rejection at overage_limit=-500, got res=%+v err=%v", res2, err)
		}
	})

	t.Run("no_overage_missing_balance_rejected", func(t *testing.T) {
		t.Parallel()
		f := newDefaultTestEngine(t)
		f.repo.setAccount(new(domain.Account{
			TenantID:       tenantID,
			AccountID:      "acct-missing-bal-strict",
			Name:           testAccountNameSynth,
			Currency:       testCurrencySynth,
			Status:         domain.AccountStatusActive,
			AdmissionEpoch: 1,
		}))
		f.repo.setMeter(tenantID, new(domain.Meter{
			TenantID:     tenantID,
			MeterID:      "meter-strict",
			AllowOverage: false,
			OverageLimit: 0,
		}))

		res, err := f.engine.AdmitEvent(t.Context(), tenantID, "acct-missing-bal-strict", "meter-strict", 10)
		if err != nil || res.Admitted || res.Reason != admission.ReasonQuotaExceeded {
			t.Fatalf("expected rejection for missing balance with allow_overage=false, got res=%+v err=%v", res, err)
		}
	})
}

func TestEngine_EpochCache_MaxEntriesLRUEviction(t *testing.T) {
	t.Parallel()

	f := newDefaultTestEngine(t)
	tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9411")
	meterID := "meter-lru"
	f.repo.setMeter(tenantID, new(domain.Meter{
		TenantID: meterIDSeedUUID(tenantID),
		MeterID:  meterID,
	}))

	total := admission.MaxEpochCacheEntries + 4
	for i := range total {
		accID := fmt.Sprintf("acct-lru-%05d", i)
		seedQuota(t, f.repo, quotaSeed{
			TenantID:  tenantID,
			AccountID: accID,
			MeterID:   meterID,
			Allocated: 100,
			Remaining: 100,
			Epoch:     1,
		})
		if err := f.engine.RehydrateQuota(t.Context(), tenantID, accID, meterID); err != nil {
			t.Fatalf("rehydrate %s failed: %v", accID, err)
		}
	}

	var calls atomic.Int64
	f.repo.setOnGetAccount(func() {
		calls.Add(1)
	})

	newestAcc := fmt.Sprintf("acct-lru-%05d", total-1)
	if _, err := f.engine.AdmitEvent(t.Context(), tenantID, newestAcc, meterID, 10); err != nil {
		t.Fatalf("newest admit failed: %v", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("expected newest entry to remain in LRU cache, got %d GetAccount calls", calls.Load())
	}

	oldestAcc := "acct-lru-00000"
	if _, err := f.engine.AdmitEvent(t.Context(), tenantID, oldestAcc, meterID, 10); err != nil {
		t.Fatalf("oldest admit failed: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected evicted oldest entry to trigger 1 rehydration, got %d", calls.Load())
	}
}

func meterIDSeedUUID(tID uuid.UUID) uuid.UUID {
	return tID
}
