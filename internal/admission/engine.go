package admission

import (
	"cmp"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/redis/go-redis/v9"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

type Result = domain.AdmissionResult

type IdempotencyClaimStatus uint8

const (
	IdempotencyClaimed IdempotencyClaimStatus = iota + 1
	IdempotencyInProgress
	IdempotencyFinalized
	IdempotencyConflict
)

type IdempotencyRecord struct {
	State, Fingerprint, Nonce, EventID string
	Remaining, Epoch                   int64
	Degraded, WALPersisted             bool
}

type IdempotencyClaimResult struct {
	Record   IdempotencyRecord
	Status   IdempotencyClaimStatus
	Degraded bool
}

const (
	MaxSafeLuaInt int64 = 9007199254740991
	MinSafeLuaInt       = -MaxSafeLuaInt

	DefaultQuotaTTL      = 48 * time.Hour
	DefaultEngineTimeout = 5 * time.Millisecond
	MaxEpochCacheEntries = 16384
	DefaultEpochCacheTTL = 2 * time.Second

	defaultClaimLeaseTTL  = 30 * time.Second
	uuidTextLen           = 36
	sha256HexLen          = sha256.Size * 2
	decimalBase           = 10
	int64BitSize          = 64
	quotaKeyPrefix        = "{"
	quotaKeyAccountSep    = ":"
	quotaKeyMeterPrefix   = "}:quota:"
	quotaKeyFixedOverhead = len(quotaKeyPrefix) + uuidTextLen + len(quotaKeyAccountSep) + len(quotaKeyMeterPrefix)
	idemKeyInfix          = "}:idem:"
	idemKeyFixedOverhead  = len(quotaKeyPrefix) + uuidTextLen + len(idemKeyInfix) + sha256HexLen
	luaAdmitTupleLen      = 3
	luaClaimTupleLen      = 9
	luaTupleStatusIdx     = 0
	luaTupleBalanceIdx    = 1
	luaTupleEpochIdx      = 2

	luaFlagDisabled = 0
	luaFlagEnabled  = 1
	luaResultOK     = int64(1)
	luaNoOverride   = ""
	luaBoolFalseStr = "0"
	luaBoolTrueStr  = "1"

	luaStatusAdmitted      int64 = 1
	luaStatusQuotaExceeded int64 = 0
	luaStatusEpochMismatch int64 = -1
	luaStatusInvalidAmount int64 = -2

	IdempotencyStateInProgress = "IN_PROGRESS"
	IdempotencyStateFinalized  = "FINALIZED"

	ReasonInvalidRequestedAmount = "ERR_INVALID_REQUESTED_AMOUNT"
	ReasonAdmitted               = "ADMITTED"
	ReasonQuotaExceeded          = domain.ReasonQuotaExceeded
	ReasonUnknownStatus          = domain.ReasonUnknownStatus
)

type RedisClient interface {
	redis.Scripter
	Del(ctx context.Context, keys ...string) *redis.IntCmd
}

type StorageRepository interface {
	PessimisticAdmit(ctx context.Context, tenantID uuid.UUID, accountID string, meterID string, deltaMicro int64) (*domain.AdmissionResult, error)
	RefundQuota(ctx context.Context, tenantID uuid.UUID, accountID string, meterID string, deltaMicro int64) error
	GetAccount(ctx context.Context, tenantID uuid.UUID, accountID string) (*domain.Account, error)
	GetMeter(ctx context.Context, tenantID uuid.UUID, meterID string) (*domain.Meter, error)
	GetQuotaBalance(ctx context.Context, tenantID uuid.UUID, accountID, meterID string) (*domain.QuotaBalance, error)
}

type IdempotencyStateLookup interface {
	LookupIdempotencyState(ctx context.Context, tenantID uuid.UUID, accountID, meterID, idempotencyKey string) (*domain.IdempotencyState, error)
}

type EngineConfig struct {
	NowFunc             func() time.Time
	DefaultTTL, Timeout time.Duration
}

type rehydrateCall struct {
	err  error
	done chan struct{}
}

type RedisEngine struct {
	rdb                 RedisClient
	repo                StorageRepository
	cb                  *CircuitBreaker
	metrics             *telemetry.Metrics
	epochs              *epochCache
	rehydrateCalls      map[epochKey]*rehydrateCall
	defaultTTL, timeout time.Duration
	rehydrateMu         sync.Mutex
	needsCacheResync    atomic.Bool
}

func (e *RedisEngine) SetMetrics(m *telemetry.Metrics) {
	e.metrics = m
}

func NewEngine(rdb RedisClient, repo StorageRepository, cb *CircuitBreaker, cfg EngineConfig) *RedisEngine {
	for _, d := range [...]struct {
		dst      *time.Duration
		fallback time.Duration
	}{
		{&cfg.DefaultTTL, DefaultQuotaTTL},
		{&cfg.Timeout, DefaultEngineTimeout},
	} {
		if *d.dst <= 0 {
			*d.dst = d.fallback
		}
	}

	return new(RedisEngine{
		rdb:            rdb,
		repo:           repo,
		cb:             cb,
		epochs:         newEpochCache(MaxEpochCacheEntries, DefaultEpochCacheTTL, cfg.NowFunc),
		rehydrateCalls: make(map[epochKey]*rehydrateCall),
		defaultTTL:     cfg.DefaultTTL,
		timeout:        cfg.Timeout,
	})
}

func (e *RedisEngine) CircuitBreaker() *CircuitBreaker {
	return e.cb
}

func QuotaKey(tenantID uuid.UUID, accountID string, meterID string) string {
	var b strings.Builder
	b.Grow(quotaKeyFixedOverhead + len(accountID) + len(meterID))
	b.WriteString(quotaKeyPrefix)
	var uuidBuf [uuidTextLen]byte
	_, _ = tenantID.AppendText(uuidBuf[:0])
	b.Write(uuidBuf[:])
	b.WriteString(quotaKeyAccountSep)
	b.WriteString(accountID)
	b.WriteString(quotaKeyMeterPrefix)
	b.WriteString(meterID)
	return b.String()
}

func IdemKey(tenantID uuid.UUID, idempotencyKey string) string {
	sum := sha256.Sum256([]byte(idempotencyKey))
	var hexBuf [sha256HexLen]byte
	hex.Encode(hexBuf[:], sum[:])

	var b strings.Builder
	b.Grow(idemKeyFixedOverhead)
	b.WriteString(quotaKeyPrefix)
	var uuidBuf [uuidTextLen]byte
	_, _ = tenantID.AppendText(uuidBuf[:0])
	b.Write(uuidBuf[:])
	b.WriteString(idemKeyInfix)
	b.Write(hexBuf[:])
	return b.String()
}

func RequestFingerprint(accountID, meterID string, deltaMicro int64) string {
	return domain.RequestFingerprint(accountID, meterID, deltaMicro)
}

type epochKey struct {
	accountID, meterID string
	tenantID           uuid.UUID
}

type epochCacheEntry struct {
	key           epochKey
	expiresAtNano int64
	epoch         int64
}

type epochCache struct {
	items      map[epochKey]*list.Element
	lru        *list.List
	nowFunc    func() time.Time
	ttl        time.Duration
	maxEntries int
	mu         sync.Mutex
}

func newEpochCache(maxEntries int, ttl time.Duration, nowFn func() time.Time) *epochCache {
	if nowFn == nil {
		nowFn = time.Now
	}
	return new(epochCache{
		items:      make(map[epochKey]*list.Element),
		lru:        list.New(),
		nowFunc:    nowFn,
		ttl:        ttl,
		maxEntries: maxEntries,
	})
}

func (c *epochCache) get(key epochKey) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.items[key]
	if !ok {
		return 0, false
	}
	entry, valid := elem.Value.(*epochCacheEntry)
	if !valid || c.nowFunc().UnixNano() >= entry.expiresAtNano {
		c.lru.Remove(elem)
		delete(c.items, key)
		return 0, false
	}
	c.lru.MoveToFront(elem)
	return entry.epoch, true
}

func (c *epochCache) set(key epochKey, epoch int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	exp := c.nowFunc().Add(c.ttl).UnixNano()
	if elem, ok := c.items[key]; ok {
		if entry, valid := elem.Value.(*epochCacheEntry); valid {
			entry.epoch = epoch
			entry.expiresAtNano = exp
			c.lru.MoveToFront(elem)
			return
		}
	}
	cloned := epochKey{
		tenantID:  key.tenantID,
		accountID: strings.Clone(key.accountID),
		meterID:   strings.Clone(key.meterID),
	}
	elem := c.lru.PushFront(new(epochCacheEntry{
		key:           cloned,
		expiresAtNano: exp,
		epoch:         epoch,
	}))
	c.items[cloned] = elem
	if c.lru.Len() > c.maxEntries {
		if back := c.lru.Back(); back != nil {
			c.lru.Remove(back)
			if evicted, valid := back.Value.(*epochCacheEntry); valid {
				delete(c.items, evicted.key)
			}
		}
	}
}

func (c *epochCache) delete(key epochKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.items[key]; ok {
		c.lru.Remove(elem)
		delete(c.items, key)
	}
}

func (c *epochCache) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.items)
	c.lru.Init()
}

func (e *RedisEngine) getCachedEpoch(tenantID uuid.UUID, accountID, meterID string) (int64, bool) {
	return e.epochs.get(epochKey{tenantID: tenantID, accountID: accountID, meterID: meterID})
}

func (e *RedisEngine) setCachedEpoch(tenantID uuid.UUID, accountID, meterID string, epoch int64) {
	e.epochs.set(epochKey{tenantID: tenantID, accountID: accountID, meterID: meterID}, epoch)
}

type luaAdmissionResponse struct {
	Status, Balance, Epoch int64
}

var (
	errStaleEpoch              = errors.New("admission: redis rehydrate_quota rejected stale epoch")
	errEmptyAccountOrMeter     = errors.New("admission: accountID and meterID must not be empty")
	errEmptyFingerprint        = errors.New("admission: request fingerprint must not be empty")
	errNilRedisClient          = errors.New("cannot rehydrate quota: redis client is nil")
	errIdempotencyClaimInvalid = errors.New("admission: redis claim_idempotency rejected invalid arguments")
	errIdempotencyFinalizeRej  = errors.New("admission: redis finalize_idempotency rejected update")
	errIdempotencyReleaseRej   = errors.New("admission: redis release_idempotency rejected release")
)

func isClientError(err error) bool {
	if err == nil {
		return false
	}
	for _, target := range [...]error{
		postgres.ErrNotFound,
		postgres.ErrAccountInactive,
		domain.ErrInvalidTenantID,
		domain.ErrEmptyAccountID,
		domain.ErrEmptyMeterID,
		domain.ErrInvalidStatus,
		domain.ErrInvalidIdentifier,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

func isNonRedisFailure(err error) bool {
	return isClientError(err) || errors.Is(err, errStaleEpoch)
}

func isCallerCtxError(ctx context.Context, err error) bool {
	return ctx.Err() != nil && errors.Is(err, ctx.Err())
}

func (e *RedisEngine) handleRedisEvalError(ctx context.Context, err error) error {
	if isCallerCtxError(ctx, err) {
		e.cb.ReleaseHalfOpenProbe()
		return ctx.Err()
	}
	if errors.Is(err, redis.ErrPoolTimeout) {
		e.cb.ReleaseHalfOpenProbe()
		return nil
	}
	e.recordRedisFailure(err)
	return nil
}

func (e *RedisEngine) recordRedisFailure(err error) {
	e.needsCacheResync.Store(true)
	if !e.cb.recordFailure() {
		return
	}
	reason := telemetry.CircuitBreakerTripReasonThreshold
	if errors.Is(err, context.DeadlineExceeded) {
		reason = telemetry.CircuitBreakerTripReasonConsecutiveTimeouts
	}
	e.metrics.RecordCircuitBreakerTrip(reason)
}

func (e *RedisEngine) rehydrateOrReplay(ctx context.Context, tenantID uuid.UUID, accountID, meterID string) (*Result, int64, bool, error) {
	if replayRes, ok := e.checkDurableIdempotencyReplay(ctx, tenantID, accountID, meterID); ok {
		return replayRes, 0, false, nil
	}
	if rehErr := e.RehydrateQuota(ctx, tenantID, accountID, meterID); rehErr != nil {
		if isCallerCtxError(ctx, rehErr) {
			return nil, 0, true, ctx.Err()
		}
		if isClientError(rehErr) {
			return nil, 0, true, rehErr
		}
		if !isNonRedisFailure(rehErr) && !errors.Is(rehErr, redis.ErrPoolTimeout) {
			e.recordRedisFailure(rehErr)
		}
		return nil, 0, false, rehErr
	}
	epoch, hasEpoch := e.getCachedEpoch(tenantID, accountID, meterID)
	if !hasEpoch {
		return nil, 0, false, errStaleEpoch
	}
	return nil, epoch, false, nil
}

func validateAdmitInputs(
	ctx context.Context,
	tenantID uuid.UUID,
	accountID, meterID string,
	deltaMicro int64,
) (*Result, error) {
	if deltaMicro <= 0 {
		return new(Result{
			Admitted:     false,
			Remaining:    0,
			CurrentEpoch: 0,
			Degraded:     false,
			Reason:       ReasonInvalidRequestedAmount,
		}), nil
	}
	if tenantID == uuid.Nil() {
		return nil, domain.ErrInvalidTenantID
	}
	if accountID == "" || meterID == "" {
		return nil, errEmptyAccountOrMeter
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	return nil, nil
}

func (e *RedisEngine) resolveAdmitEpoch(
	ctx context.Context,
	tenantID uuid.UUID,
	accountID, meterID string,
	deltaMicro int64,
) (int64, *Result, error) {
	replayRes, epoch, clientErr, rehErr := e.rehydrateOrReplay(ctx, tenantID, accountID, meterID)
	if replayRes != nil {
		e.cb.ReleaseHalfOpenProbe()
		return 0, replayRes, nil
	}
	if rehErr == nil {
		return epoch, nil, nil
	}
	if clientErr || isNonRedisFailure(rehErr) || errors.Is(rehErr, redis.ErrPoolTimeout) {
		e.cb.ReleaseHalfOpenProbe()
	}
	if clientErr {
		return 0, nil, rehErr
	}
	res, err := e.degradeToPostgres(ctx, tenantID, accountID, meterID, deltaMicro, telemetry.FallbackReasonDegraded)
	return 0, res, err
}

func (e *RedisEngine) evalAdmitWithFallback(
	ctx context.Context,
	tenantID uuid.UUID,
	accountID, meterID, key string,
	deltaMicro, expectedEpoch int64,
) (*luaAdmissionResponse, *Result, error) {
	luaRes, err := e.evalAdmitEvent(ctx, key, deltaMicro, expectedEpoch)
	if err == nil && luaRes != nil {
		return luaRes, nil, nil
	}
	if err != nil {
		if ctxErr := e.handleRedisEvalError(ctx, err); ctxErr != nil {
			return nil, nil, ctxErr
		}
	}
	fallbackRes, fallbackErr := e.degradeToPostgres(ctx, tenantID, accountID, meterID, deltaMicro, telemetry.FallbackReasonDegraded)
	return nil, fallbackRes, fallbackErr
}

func (e *RedisEngine) resolveAndEvalAdmit(
	ctx context.Context,
	tenantID uuid.UUID,
	accountID, meterID, key string,
	deltaMicro int64,
) (*luaAdmissionResponse, *Result, error) {
	epoch, earlyRes, err := e.resolveAdmitEpoch(ctx, tenantID, accountID, meterID, deltaMicro)
	if earlyRes != nil || err != nil {
		return nil, earlyRes, err
	}
	return e.evalAdmitWithFallback(ctx, tenantID, accountID, meterID, key, deltaMicro, epoch)
}

func (e *RedisEngine) finalizeAdmitLuaResponse(
	ctx context.Context,
	tenantID uuid.UUID,
	accountID, meterID string,
	deltaMicro int64,
	res *luaAdmissionResponse,
) (*Result, error) {
	switch res.Status {
	case luaStatusAdmitted, luaStatusQuotaExceeded:
		e.cb.RecordSuccess()
		e.setCachedEpoch(tenantID, accountID, meterID, res.Epoch)
		admitted := res.Status == luaStatusAdmitted
		reason := ReasonQuotaExceeded
		if admitted {
			reason = ReasonAdmitted
		}
		return new(Result{
			Admitted:     admitted,
			Remaining:    res.Balance,
			CurrentEpoch: res.Epoch,
			Degraded:     false,
			Reason:       reason,
		}), nil

	case luaStatusEpochMismatch:
		e.cb.ReleaseHalfOpenProbe()
		return e.degradeToPostgres(ctx, tenantID, accountID, meterID, deltaMicro, telemetry.FallbackReasonDegraded)

	case luaStatusInvalidAmount:
		e.cb.ReleaseHalfOpenProbe()
		return new(Result{
			Admitted:     false,
			Remaining:    res.Balance,
			CurrentEpoch: res.Epoch,
			Degraded:     false,
			Reason:       ReasonInvalidRequestedAmount,
		}), nil

	default:
		e.cb.ReleaseHalfOpenProbe()
		return new(Result{
			Admitted:     false,
			Remaining:    res.Balance,
			CurrentEpoch: res.Epoch,
			Degraded:     false,
			Reason:       ReasonUnknownStatus,
		}), nil
	}
}

func (e *RedisEngine) admitViaRedis(
	ctx context.Context,
	tenantID uuid.UUID,
	accountID, meterID string,
	deltaMicro int64,
) (*Result, error) {
	key := QuotaKey(tenantID, accountID, meterID)
	var luaRes *luaAdmissionResponse
	var earlyRes *Result
	var err error

	expectedEpoch, hasEpoch := e.getCachedEpoch(tenantID, accountID, meterID)
	if hasEpoch {
		luaRes, earlyRes, err = e.evalAdmitWithFallback(ctx, tenantID, accountID, meterID, key, deltaMicro, expectedEpoch)
	} else {
		luaRes, earlyRes, err = e.resolveAndEvalAdmit(ctx, tenantID, accountID, meterID, key, deltaMicro)
	}
	if earlyRes != nil || err != nil {
		return earlyRes, err
	}
	if luaRes == nil {
		return e.degradeToPostgres(ctx, tenantID, accountID, meterID, deltaMicro, telemetry.FallbackReasonDegraded)
	}

	if luaRes.Status == luaStatusEpochMismatch {
		luaRes, earlyRes, err = e.resolveAndEvalAdmit(ctx, tenantID, accountID, meterID, key, deltaMicro)
		if earlyRes != nil || err != nil {
			return earlyRes, err
		}
		if luaRes == nil {
			return e.degradeToPostgres(ctx, tenantID, accountID, meterID, deltaMicro, telemetry.FallbackReasonDegraded)
		}
	}

	return e.finalizeAdmitLuaResponse(ctx, tenantID, accountID, meterID, deltaMicro, luaRes)
}

func (e *RedisEngine) AdmitEvent(
	ctx context.Context,
	tenantID uuid.UUID,
	accountID string,
	meterID string,
	deltaMicro int64,
) (finalRes *Result, err error) {
	start := time.Now()
	defer func() {
		mode := telemetry.AdmissionModeRedisLua
		if finalRes != nil && finalRes.Degraded {
			mode = telemetry.AdmissionModePostgresFallback
		}
		e.metrics.ObserveAdmissionDuration(mode, time.Since(start))
	}()

	if earlyRes, valErr := validateAdmitInputs(ctx, tenantID, accountID, meterID, deltaMicro); earlyRes != nil || valErr != nil {
		return earlyRes, valErr
	}

	if deltaMicro >= MaxSafeLuaInt || e.rdb == nil {
		return e.degradeToPostgres(ctx, tenantID, accountID, meterID, deltaMicro, telemetry.FallbackReasonDegraded)
	}
	if !e.cb.Allow() {
		e.needsCacheResync.Store(true)
		return e.degradeToPostgres(ctx, tenantID, accountID, meterID, deltaMicro, telemetry.FallbackReasonBreakerOpen)
	}

	if e.needsCacheResync.CompareAndSwap(true, false) {
		e.epochs.clear()
	}

	return e.admitViaRedis(ctx, tenantID, accountID, meterID, deltaMicro)
}

func (e *RedisEngine) evalAdmitEvent(ctx context.Context, key string, deltaMicro, expectedEpoch int64) (*luaAdmissionResponse, error) {
	evalCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	vals, err := admitEventScript.Run(evalCtx, e.rdb, []string{key}, deltaMicro, luaNoOverride, luaNoOverride, expectedEpoch).Int64Slice()
	if err != nil {
		return nil, err
	}
	if len(vals) != luaAdmitTupleLen {
		return nil, fmt.Errorf("unexpected lua response tuple length: got %d, want %d", len(vals), luaAdmitTupleLen)
	}
	return new(luaAdmissionResponse{
		Status:  vals[luaTupleStatusIdx],
		Balance: vals[luaTupleBalanceIdx],
		Epoch:   vals[luaTupleEpochIdx],
	}), nil
}

func (e *RedisEngine) degradeToPostgres(
	ctx context.Context,
	tenantID uuid.UUID,
	accountID string,
	meterID string,
	deltaMicro int64,
	reason string,
) (*Result, error) {
	e.metrics.RecordAdmissionFallback(reason)
	res, err := e.repo.PessimisticAdmit(ctx, tenantID, accountID, meterID, deltaMicro)
	if err != nil {
		return nil, err
	}
	e.setCachedEpoch(tenantID, accountID, meterID, res.CurrentEpoch)
	e.metrics.SetAdmissionCurrentEpoch(telemetry.ResourcePostgres, res.CurrentEpoch)
	return res, nil
}

func (e *RedisEngine) checkDurableIdempotencyReplay(ctx context.Context, tenantID uuid.UUID, accountID, meterID string) (*Result, bool) {
	idemKey, hasIdem := postgres.IdempotencyKeyFromContext(ctx)
	if !hasIdem {
		return nil, false
	}
	replayRes, err := e.LookupDurableReplay(ctx, tenantID, accountID, meterID, idemKey, "")
	if err != nil || replayRes == nil || !replayRes.Replay {
		return nil, false
	}
	return replayRes, true
}

func (e *RedisEngine) RehydrateQuota(ctx context.Context, tenantID uuid.UUID, accountID string, meterID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := epochKey{
		tenantID:  tenantID,
		accountID: accountID,
		meterID:   meterID,
	}

	e.rehydrateMu.Lock()
	if active, exists := e.rehydrateCalls[key]; exists {
		e.rehydrateMu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-active.done:
			return active.err
		}
	}
	call := new(rehydrateCall{done: make(chan struct{})})
	e.rehydrateCalls[key] = call
	e.rehydrateMu.Unlock()

	defer func() {
		e.rehydrateMu.Lock()
		delete(e.rehydrateCalls, key)
		e.rehydrateMu.Unlock()
		close(call.done)
	}()

	call.err = e.rehydrateQuotaOnce(ctx, tenantID, accountID, meterID)
	return call.err
}

func (e *RedisEngine) rehydrateQuotaOnce(ctx context.Context, tenantID uuid.UUID, accountID string, meterID string) error {
	acc, err := e.repo.GetAccount(ctx, tenantID, accountID)
	if err != nil {
		return fmt.Errorf("failed fetching account for rehydration: %w", err)
	}
	e.metrics.SetAdmissionCurrentEpoch(telemetry.ResourceRehydrate, acc.AdmissionEpoch)

	meter, err := e.repo.GetMeter(ctx, tenantID, meterID)
	if err != nil {
		return fmt.Errorf("failed fetching meter for rehydration: %w", err)
	}

	qb, err := e.repo.GetQuotaBalance(ctx, tenantID, accountID, meterID)
	var remaining int64
	switch {
	case errors.Is(err, postgres.ErrNotFound):
		remaining = 0
	case err != nil:
		return fmt.Errorf("failed fetching quota balance for rehydration: %w", err)
	case qb != nil:
		remaining = qb.RemainingAmount
	}

	if remaining >= MaxSafeLuaInt || remaining <= MinSafeLuaInt ||
		meter.OverageLimit <= MinSafeLuaInt || meter.OverageLimit >= MaxSafeLuaInt ||
		acc.AdmissionEpoch >= MaxSafeLuaInt || acc.AdmissionEpoch < 0 {
		if e.rdb != nil {
			key := QuotaKey(tenantID, accountID, meterID)
			evalCtx, cancel := context.WithTimeout(ctx, e.timeout)
			defer cancel()
			_ = e.rdb.Del(evalCtx, key).Err()
		}
		e.epochs.delete(epochKey{tenantID: tenantID, accountID: accountID, meterID: meterID})
		return nil
	}

	if e.rdb == nil {
		return errNilRedisClient
	}
	allowOverage := luaFlagDisabled
	if meter.AllowOverage {
		allowOverage = luaFlagEnabled
	}

	key := QuotaKey(tenantID, accountID, meterID)
	ttlSec := max(int64(1), int64(e.defaultTTL.Seconds()))

	evalCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	rehydrated, err := rehydrateScript.Run(evalCtx, e.rdb, []string{key}, remaining, meter.OverageLimit, allowOverage, acc.AdmissionEpoch, ttlSec).Int64()
	if err != nil {
		return fmt.Errorf("redis rehydrate_quota script execution failed: %w", err)
	}
	if rehydrated != luaResultOK {
		return fmt.Errorf("%w %d", errStaleEpoch, acc.AdmissionEpoch)
	}

	e.setCachedEpoch(tenantID, accountID, meterID, acc.AdmissionEpoch)
	return nil
}

func (e *RedisEngine) RefundQuota(ctx context.Context, tenantID uuid.UUID, accountID string, meterID string, deltaMicro int64, degraded bool) error {
	if deltaMicro <= 0 {
		return nil
	}
	if degraded {
		return e.repo.RefundQuota(ctx, tenantID, accountID, meterID, deltaMicro)
	}
	if e.rdb == nil || deltaMicro >= MaxSafeLuaInt {
		return nil
	}
	key := QuotaKey(tenantID, accountID, meterID)
	expectedEpoch, _ := e.getCachedEpoch(tenantID, accountID, meterID)
	evalCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	refunded, err := refundQuotaScript.Run(evalCtx, e.rdb, []string{key}, deltaMicro, expectedEpoch).Int64()
	if err != nil {
		return fmt.Errorf("redis refund failed: %w", err)
	}
	if refunded != luaResultOK {
		return fmt.Errorf("redis refund_quota rejected refund (status %d)", refunded)
	}
	return nil
}

func isNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, postgres.ErrNotFound) {
		return true
	}
	dErr, ok := errors.AsType[*domain.Error](err)
	return ok && dErr != nil && dErr.Code == domain.CodeNotFound
}

func validateStateFingerprint(st *domain.IdempotencyState, accountID, meterID, fingerprint string) error {
	if fingerprint == "" {
		return nil
	}
	storedFP := st.RequestFingerprint
	if storedFP == "" && (st.AccountID != "" || st.MeterID != "" || st.Amount > 0) {
		storedFP = RequestFingerprint(cmp.Or(st.AccountID, accountID), cmp.Or(st.MeterID, meterID), st.Amount)
	}
	if storedFP != "" && storedFP != fingerprint {
		return domain.NewError(domain.CodeDuplicateEvent, "idempotency key reused with conflicting parameters")
	}
	return nil
}

func lookupDurableReplayFromState(
	ctx context.Context,
	stateLookup IdempotencyStateLookup,
	tenantID uuid.UUID,
	accountID, meterID, idempotencyKey, fingerprint string,
) (*Result, error) {
	st, err := stateLookup.LookupIdempotencyState(ctx, tenantID, accountID, meterID, idempotencyKey)
	if isNotFoundError(err) {
		return nil, nil
	}
	if err != nil || st == nil {
		return nil, err
	}
	if !st.WALPersisted && !st.HasCommittedRes {
		return nil, nil
	}
	if fpErr := validateStateFingerprint(st, accountID, meterID, fingerprint); fpErr != nil {
		return nil, fpErr
	}
	return new(Result{
		Admitted:     true,
		Replay:       st.WALPersisted,
		Degraded:     !st.WALPersisted,
		EventID:      st.EventID,
		Remaining:    st.Remaining,
		CurrentEpoch: st.CurrentEpoch,
		Reason:       ReasonAdmitted,
	}), nil
}

func (e *RedisEngine) LookupDurableReplay(
	ctx context.Context,
	tenantID uuid.UUID,
	accountID, meterID, idempotencyKey, fingerprint string,
) (*Result, error) {
	if e.repo == nil || idempotencyKey == "" {
		return nil, nil
	}
	if stateLookup, ok := e.repo.(IdempotencyStateLookup); ok {
		return lookupDurableReplayFromState(ctx, stateLookup, tenantID, accountID, meterID, idempotencyKey, fingerprint)
	}

	lookup, ok := e.repo.(postgres.IdempotencyReplayLookup)
	if !ok {
		return nil, nil
	}
	replayRes, err := lookup.LookupIdempotencyReplay(ctx, tenantID, accountID, meterID, idempotencyKey)
	if isNotFoundError(err) {
		return nil, nil
	}
	if err != nil || replayRes == nil || !replayRes.Replay {
		return nil, err
	}
	return replayRes, nil
}

func (e *RedisEngine) fallbackDurableClaim(
	ctx context.Context,
	tenantID uuid.UUID,
	accountID, meterID, idempotencyKey, fingerprint string,
) (*IdempotencyClaimResult, error) {
	replayRes, err := e.LookupDurableReplay(ctx, tenantID, accountID, meterID, idempotencyKey, fingerprint)
	if err != nil {
		if dErr, ok := errors.AsType[*domain.Error](err); ok && dErr != nil && dErr.Code == domain.CodeDuplicateEvent {
			return new(IdempotencyClaimResult{
				Status:   IdempotencyConflict,
				Degraded: true,
			}), nil
		}
		return nil, err
	}
	if replayRes != nil {
		return new(IdempotencyClaimResult{
			Status:   IdempotencyFinalized,
			Degraded: true,
			Record: IdempotencyRecord{
				State:        IdempotencyStateFinalized,
				Fingerprint:  fingerprint,
				EventID:      replayRes.EventID,
				Remaining:    replayRes.Remaining,
				Epoch:        replayRes.CurrentEpoch,
				Degraded:     true,
				WALPersisted: replayRes.Replay,
			},
		}), nil
	}
	return new(IdempotencyClaimResult{
		Status:   IdempotencyClaimed,
		Degraded: true,
		Record: IdempotencyRecord{
			State:       IdempotencyStateInProgress,
			Fingerprint: fingerprint,
			Degraded:    true,
		},
	}), nil
}

func (e *RedisEngine) ClaimIdempotency(
	ctx context.Context,
	tenantID uuid.UUID,
	accountID, meterID, idempotencyKey, fingerprint string,
	ttl time.Duration,
) (*IdempotencyClaimResult, error) {
	if tenantID == uuid.Nil() {
		return nil, domain.ErrInvalidTenantID
	}
	if accountID == "" || meterID == "" {
		return nil, errEmptyAccountOrMeter
	}
	if idempotencyKey == "" {
		return nil, domain.ErrEmptyIdempotencyKey
	}
	if fingerprint == "" {
		return nil, errEmptyFingerprint
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if ttl <= 0 {
		ttl = defaultClaimLeaseTTL
	}

	if e.rdb == nil || !e.cb.Allow() {
		return e.fallbackDurableClaim(ctx, tenantID, accountID, meterID, idempotencyKey, fingerprint)
	}

	nonce := uuid.NewV7().String()
	key := IdemKey(tenantID, idempotencyKey)
	ttlMs := max(int64(1), ttl.Milliseconds())

	evalCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	rawSlice, err := claimIdempotencyScript.Run(evalCtx, e.rdb, []string{key}, fingerprint, nonce, ttlMs).Slice()
	if err != nil {
		if ctxErr := e.handleRedisEvalError(ctx, err); ctxErr != nil {
			return nil, ctxErr
		}
		return e.fallbackDurableClaim(ctx, tenantID, accountID, meterID, idempotencyKey, fingerprint)
	}

	rec, status, parseErr := parseClaimIdempotencyTuple(rawSlice)
	if parseErr != nil {
		e.cb.ReleaseHalfOpenProbe()
		return nil, parseErr
	}
	e.cb.RecordSuccess()
	return new(IdempotencyClaimResult{
		Status: status,
		Record: rec,
	}), nil
}

func (e *RedisEngine) FinalizeIdempotency(
	ctx context.Context,
	tenantID uuid.UUID,
	idempotencyKey, nonce string,
	rec IdempotencyRecord,
	ttl time.Duration,
) error {
	if tenantID == uuid.Nil() {
		return domain.ErrInvalidTenantID
	}
	if idempotencyKey == "" {
		return domain.ErrEmptyIdempotencyKey
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if ttl <= 0 {
		ttl = e.defaultTTL
	}
	if e.rdb == nil || e.cb.PeekState() != StateClosed {
		return nil
	}

	degradedStr := luaBoolFalseStr
	if rec.Degraded {
		degradedStr = luaBoolTrueStr
	}
	walStr := luaBoolFalseStr
	if rec.WALPersisted {
		walStr = luaBoolTrueStr
	}

	key := IdemKey(tenantID, idempotencyKey)
	ttlMs := max(int64(1), ttl.Milliseconds())

	evalCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	res, err := finalizeIdempotencyScript.Run(
		evalCtx,
		e.rdb,
		[]string{key},
		nonce,
		rec.Fingerprint,
		rec.EventID,
		strconv.FormatInt(rec.Remaining, decimalBase),
		strconv.FormatInt(rec.Epoch, decimalBase),
		degradedStr,
		walStr,
		ttlMs,
	).Int64()
	if err != nil {
		return err
	}
	if res != luaResultOK {
		return errIdempotencyFinalizeRej
	}
	return nil
}

func (e *RedisEngine) ReleaseIdempotency(
	ctx context.Context,
	tenantID uuid.UUID,
	idempotencyKey, nonce string,
) error {
	if tenantID == uuid.Nil() {
		return domain.ErrInvalidTenantID
	}
	if idempotencyKey == "" || nonce == "" {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if e.rdb == nil || e.cb.PeekState() != StateClosed {
		return nil
	}

	key := IdemKey(tenantID, idempotencyKey)
	evalCtx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()

	res, err := releaseIdempotencyScript.Run(evalCtx, e.rdb, []string{key}, nonce).Int64()
	if err != nil {
		return err
	}
	if res != luaResultOK {
		return errIdempotencyReleaseRej
	}
	return nil
}

func parseClaimIdempotencyTuple(vals []any) (IdempotencyRecord, IdempotencyClaimStatus, error) {
	if len(vals) != luaClaimTupleLen {
		return IdempotencyRecord{}, 0, fmt.Errorf("unexpected claim_idempotency tuple length: got %d, want %d", len(vals), luaClaimTupleLen)
	}
	strAt := func(idx int) string {
		if vals[idx] == nil {
			return ""
		}
		switch v := vals[idx].(type) {
		case string:
			return v
		case int64:
			return strconv.FormatInt(v, decimalBase)
		default:
			return fmt.Sprint(v)
		}
	}

	code := strAt(0)
	if code == "-1" {
		return IdempotencyRecord{}, 0, errIdempotencyClaimInvalid
	}

	var status IdempotencyClaimStatus
	switch code {
	case "1":
		status = IdempotencyClaimed
	case "2":
		status = IdempotencyInProgress
	case "3":
		status = IdempotencyFinalized
	case "4":
		status = IdempotencyConflict
	default:
		return IdempotencyRecord{}, 0, fmt.Errorf("unexpected claim_idempotency status code %q", code)
	}

	remaining, _ := strconv.ParseInt(strAt(5), decimalBase, int64BitSize)
	epoch, _ := strconv.ParseInt(strAt(6), decimalBase, int64BitSize)

	return IdempotencyRecord{
		State:        strAt(1),
		Fingerprint:  strAt(2),
		Nonce:        strAt(3),
		EventID:      strAt(4),
		Remaining:    remaining,
		Epoch:        epoch,
		Degraded:     strAt(7) == luaBoolTrueStr,
		WALPersisted: strAt(8) == luaBoolTrueStr,
	}, status, nil
}
