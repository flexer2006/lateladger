//go:build integration

package admission_test

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/redis/go-redis/v9"

	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/tests/dockertunnel"
)

const (
	integRedisDefaultAddr    = "127.0.0.1:6379"
	integRedisContainerName  = "lateledger-redis"
	integRedisContainerPort  = "6379"
	integRedisOpTimeout      = 5 * time.Second
	integLargeSafeBalance    = "100000000000000"
	integLargeSafeRefund     = "500"
	integLargeSafePostRefund = "100000000000500"
	integLuaScriptTTLSec     = 172800
	integClaimLeaseMs        = 30000
	integFinalizeTTLMs       = 60000
)

func newLiveRedisClient(t *testing.T) *redis.Client {
	t.Helper()

	addr := strings.TrimSpace(os.Getenv("LATELEDGER_REDIS_ADDR"))
	if addr == "" {
		addr = strings.TrimSpace(os.Getenv("REDIS_ADDR"))
	}
	if addr == "" {
		if dockertunnel.IsTCPReachable(t.Context(), integRedisDefaultAddr) {
			addr = integRedisDefaultAddr
		} else {
			tunnelAddr, err := dockertunnel.StartForTest(t, integRedisContainerName, integRedisContainerPort)
			if err != nil {
				t.Fatalf("start local redis tunnel: %v", err)
			}
			addr = tunnelAddr
		}
	}

	rdb := redis.NewClient(new(redis.Options{
		Addr:                  addr,
		DialTimeout:           integRedisOpTimeout,
		ReadTimeout:           integRedisOpTimeout,
		WriteTimeout:          integRedisOpTimeout,
		PoolTimeout:           integRedisOpTimeout,
		ContextTimeoutEnabled: true,
	}))
	t.Cleanup(func() {
		_ = rdb.Close()
	})

	ctx, cancel := context.WithTimeout(t.Context(), integRedisOpTimeout)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping live redis (%s): %v", addr, err)
	}
	return rdb
}

func TestIntegration_RedisLuaScripts_LiveRedis(t *testing.T) {
	rdb := newLiveRedisClient(t)
	ctx := t.Context()

	rehydrateScript := redis.NewScript(admission.RehydrateQuotaScript)
	admitScript := redis.NewScript(admission.AdmitEventScript)
	refundScript := redis.NewScript(admission.RefundQuotaScript)
	claimScript := redis.NewScript(admission.ClaimIdempotencyScript)
	finalizeScript := redis.NewScript(admission.FinalizeIdempotencyScript)
	releaseScript := redis.NewScript(admission.ReleaseIdempotencyScript)

	tenantID := uuid.NewV7()
	quotaKey := admission.QuotaKey(tenantID, "acct-integ-lua", "meter-integ-lua")
	idemKey := admission.IdemKey(tenantID, "idem-integ-lua-"+uuid.NewV7().String())
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), integRedisOpTimeout)
		defer cancel()
		_ = rdb.Del(cleanCtx, quotaKey, idemKey).Err()
	})

	rehydRes, err := rehydrateScript.Run(ctx, rdb, []string{quotaKey}, integLargeSafeBalance, 0, 0, 1, integLuaScriptTTLSec).Int64()
	if err != nil || rehydRes != 1 {
		t.Fatalf("live rehydrate_quota.lua failed: res=%d err=%v", rehydRes, err)
	}

	storedBal, err := rdb.HGet(ctx, quotaKey, "balance").Result()
	if err != nil || storedBal != integLargeSafeBalance {
		t.Fatalf("Lua 5.1 integer formatting check failed: got %q, want %q (err=%v)", storedBal, integLargeSafeBalance, err)
	}
	ttlDur, err := rdb.TTL(ctx, quotaKey).Result()
	if err != nil || ttlDur <= 0 {
		t.Fatalf("expected positive Redis TTL after rehydrate, got %v (err=%v)", ttlDur, err)
	}

	staleRes, err := rehydrateScript.Run(ctx, rdb, []string{quotaKey}, 1, 0, 0, 0, integLuaScriptTTLSec).Int64()
	if err != nil || staleRes != 0 {
		t.Fatalf("expected stale epoch 0 rejected, got res=%d err=%v", staleRes, err)
	}
	sameEpochRes, err := rehydrateScript.Run(ctx, rdb, []string{quotaKey}, 1, 0, 0, 1, integLuaScriptTTLSec).Int64()
	if err != nil || sameEpochRes != 1 {
		t.Fatalf("expected R-CRD-001 equal-epoch no-op to return 1, got res=%d err=%v", sameEpochRes, err)
	}
	preservedBal, err := rdb.HGet(ctx, quotaKey, "balance").Result()
	if err != nil || preservedBal != integLargeSafeBalance {
		t.Fatalf("R-CRD-001 equal-epoch no-op clobbered balance: got %q, want %q", preservedBal, integLargeSafeBalance)
	}

	admitTuple, err := admitScript.Run(ctx, rdb, []string{quotaKey}, 500, "", "", 1).Int64Slice()
	if err != nil || len(admitTuple) != 3 || admitTuple[0] != 1 || admitTuple[1] != 99999999999500 || admitTuple[2] != 1 {
		t.Fatalf("admit_event.lua failed: tuple=%v err=%v", admitTuple, err)
	}

	refundRes, err := refundScript.Run(ctx, rdb, []string{quotaKey}, integLargeSafeRefund, 1).Int64()
	if err != nil || refundRes != 1 {
		t.Fatalf("refund_quota.lua failed: res=%d err=%v", refundRes, err)
	}
	afterRefundBal, err := rdb.HGet(ctx, quotaKey, "balance").Result()
	if err != nil || afterRefundBal != integLargeSafeBalance {
		t.Fatalf("refund balance mismatch: got %q, want %q", afterRefundBal, integLargeSafeBalance)
	}

	refundPlusRes, err := refundScript.Run(ctx, rdb, []string{quotaKey}, integLargeSafeRefund, 1).Int64()
	if err != nil || refundPlusRes != 1 {
		t.Fatalf("second refund_quota.lua failed: res=%d err=%v", refundPlusRes, err)
	}
	postLargeBal, err := rdb.HGet(ctx, quotaKey, "balance").Result()
	if err != nil || postLargeBal != integLargeSafePostRefund {
		t.Fatalf("Lua 5.1 refund formatting mismatch: got %q, want %q", postLargeBal, integLargeSafePostRefund)
	}

	fp := admission.RequestFingerprint("acct-integ-lua", "meter-integ-lua", 500)
	claimVals, err := claimScript.Run(ctx, rdb, []string{idemKey}, fp, "nonce-a", integClaimLeaseMs).Slice()
	if err != nil || len(claimVals) != 9 || fmt.Sprint(claimVals[0]) != "1" {
		t.Fatalf("claim_idempotency.lua failed: vals=%v err=%v", claimVals, err)
	}
	pttl, err := rdb.PTTL(ctx, idemKey).Result()
	if err != nil || pttl <= 0 {
		t.Fatalf("expected positive PTTL on claimed idempotency key, got %v (err=%v)", pttl, err)
	}

	wrongRelease, err := releaseScript.Run(ctx, rdb, []string{idemKey}, "nonce-wrong").Int64()
	if err != nil || wrongRelease != 0 {
		t.Fatalf("release_idempotency.lua with wrong nonce should return 0, got %d (err=%v)", wrongRelease, err)
	}
	rightRelease, err := releaseScript.Run(ctx, rdb, []string{idemKey}, "nonce-a").Int64()
	if err != nil || rightRelease != 1 {
		t.Fatalf("release_idempotency.lua with matching nonce failed: %d (err=%v)", rightRelease, err)
	}

	reClaimVals, err := claimScript.Run(ctx, rdb, []string{idemKey}, fp, "nonce-b", integClaimLeaseMs).Slice()
	if err != nil || len(reClaimVals) != 9 || fmt.Sprint(reClaimVals[0]) != "1" {
		t.Fatalf("re-claim after release failed: vals=%v err=%v", reClaimVals, err)
	}

	finRes, err := finalizeScript.Run(ctx, rdb, []string{idemKey}, "nonce-b", fp, "ev-integ-1", "99500", "1", "0", "1", integFinalizeTTLMs).Int64()
	if err != nil || finRes != 1 {
		t.Fatalf("finalize_idempotency.lua failed: res=%d err=%v", finRes, err)
	}

	releaseAfterFin, err := releaseScript.Run(ctx, rdb, []string{idemKey}, "nonce-b").Int64()
	if err != nil || releaseAfterFin != 0 {
		t.Fatalf("release_idempotency.lua on FINALIZED must return 0, got %d (err=%v)", releaseAfterFin, err)
	}

	replayVals, err := claimScript.Run(ctx, rdb, []string{idemKey}, fp, "nonce-c", integClaimLeaseMs).Slice()
	if err != nil || len(replayVals) != 9 || fmt.Sprint(replayVals[0]) != "3" || fmt.Sprint(replayVals[4]) != "ev-integ-1" {
		t.Fatalf("finalized replay failed: vals=%v err=%v", replayVals, err)
	}

	conflictVals, err := claimScript.Run(ctx, rdb, []string{idemKey}, admission.RequestFingerprint("acct-integ-lua", "meter-integ-lua", 999), "nonce-d", integClaimLeaseMs).Slice()
	if err != nil || len(conflictVals) != 9 || fmt.Sprint(conflictVals[0]) != "4" {
		t.Fatalf("expected conflict status 4, got vals=%v err=%v", conflictVals, err)
	}
}

func TestIntegration_RedisEngine_LiveRedisEndToEnd(t *testing.T) {
	rdb := newLiveRedisClient(t)
	ctx := t.Context()

	repo := newMockStorageRepo()
	cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{})
	engine := admission.NewEngine(rdb, repo, cb, admission.EngineConfig{
		Timeout: integRedisOpTimeout,
	})

	tenantID := uuid.NewV7()
	accountID := "acct-integ-engine-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	meterID := "meter-integ-engine"
	idemKey := "idem-integ-engine-" + uuid.NewV7().String()
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), integRedisOpTimeout)
		defer cancel()
		_ = rdb.Del(cleanCtx, admission.QuotaKey(tenantID, accountID, meterID), admission.IdemKey(tenantID, idemKey)).Err()
	})

	seedQuota(t, repo, quotaSeed{
		TenantID:  tenantID,
		AccountID: accountID,
		MeterID:   meterID,
		Allocated: 1000,
		Remaining: 1000,
		Epoch:     1,
	})

	fp := admission.RequestFingerprint(accountID, meterID, 250)
	claim, err := engine.ClaimIdempotency(ctx, tenantID, accountID, meterID, idemKey, fp, 30*time.Second)
	if err != nil || claim.Status != admission.IdempotencyClaimed || claim.Degraded {
		t.Fatalf("ClaimIdempotency failed: claim=%+v err=%v", claim, err)
	}

	res, err := engine.AdmitEvent(ctx, tenantID, accountID, meterID, 250)
	if err != nil || !res.Admitted || res.Degraded || res.Remaining != 750 || res.CurrentEpoch != 1 {
		t.Fatalf("AdmitEvent failed: res=%+v err=%v", res, err)
	}

	if finErr := engine.FinalizeIdempotency(ctx, tenantID, idemKey, claim.Record.Nonce, admission.IdempotencyRecord{
		Fingerprint:  fp,
		EventID:      "ev-live-1",
		Remaining:    res.Remaining,
		Epoch:        res.CurrentEpoch,
		WALPersisted: true,
	}, time.Minute); finErr != nil {
		t.Fatalf("FinalizeIdempotency failed: %v", finErr)
	}

	replay, err := engine.ClaimIdempotency(ctx, tenantID, accountID, meterID, idemKey, fp, 30*time.Second)
	if err != nil || replay.Status != admission.IdempotencyFinalized || replay.Record.EventID != "ev-live-1" || replay.Record.Remaining != 750 {
		t.Fatalf("replay ClaimIdempotency failed: replay=%+v err=%v", replay, err)
	}
}
