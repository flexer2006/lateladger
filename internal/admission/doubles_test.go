package admission_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/redis/go-redis/v9"

	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
)

const (
	testAccountNameSynth          = "synth-account"
	testCurrencySynth             = "XXX"
	testReasonAdmittedFallback    = "ADMITTED_FALLBACK"
	testDefaultCBFailureThreshold = 3
	testDefaultCBResetTimeout     = time.Second
	testDefaultEngineTimeout      = 50 * time.Millisecond

	mockDecimalBase       = 10
	mockInt64BitSize      = 64
	mockAdmitMinArgs      = 4
	mockRehydrateMinArgs  = 4
	mockRefundMinArgs     = 1
	mockRefundEpochArgIdx = 1
	mockLuaAdmitted       = int64(1)
	mockLuaQuotaExceeded  = int64(0)
	mockLuaEpochMismatch  = int64(-1)
	mockLuaInvalidAmount  = int64(-2)
	mockLuaOK             = int64(1)
	mockLuaReject         = int64(0)
)

var (
	errMockRedisRefused  = errors.New("redis: connection refused")
	errMockUnknownScript = errors.New("unknown script")

	admitSha   = redis.NewScript(admission.AdmitEventScript).Hash()
	rehydSha   = redis.NewScript(admission.RehydrateQuotaScript).Hash()
	refundSha  = redis.NewScript(admission.RefundQuotaScript).Hash()
	claimSha   = redis.NewScript(admission.ClaimIdempotencyScript).Hash()
	finalSha   = redis.NewScript(admission.FinalizeIdempotencyScript).Hash()
	releaseSha = redis.NewScript(admission.ReleaseIdempotencyScript).Hash()
)

type mockStorageRepo struct {
	idemLookupErr           error
	accounts                map[string]*domain.Account
	meters                  map[string]*domain.Meter
	balances                map[string]*domain.QuotaBalance
	idemStates              map[string]*domain.IdempotencyState
	onGetAccount            func()
	admitCalls, refundCalls atomic.Int64
	mu                      sync.Mutex
}

func newMockStorageRepo() *mockStorageRepo {
	return new(mockStorageRepo{
		accounts:   make(map[string]*domain.Account),
		meters:     make(map[string]*domain.Meter),
		balances:   make(map[string]*domain.QuotaBalance),
		idemStates: make(map[string]*domain.IdempotencyState),
	})
}

func mockPairKey(tID uuid.UUID, id string) string {
	return fmt.Sprintf("%s:%s", tID, id)
}

func mockBalanceKey(tID uuid.UUID, aID, mID string) string {
	return fmt.Sprintf("%s:%s:%s", tID, aID, mID)
}

func (m *mockStorageRepo) getAdmitCalls() int64  { return m.admitCalls.Load() }
func (m *mockStorageRepo) getRefundCalls() int64 { return m.refundCalls.Load() }

func (m *mockStorageRepo) getBalance(tenantID uuid.UUID, accountID, meterID string) (domain.QuotaBalance, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.balances[mockBalanceKey(tenantID, accountID, meterID)]
	if !ok || b == nil {
		return domain.QuotaBalance{}, false
	}
	return *b, true
}

func (m *mockStorageRepo) setAccount(acc *domain.Account) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.accounts[mockPairKey(acc.TenantID, acc.AccountID)] = new(*acc)
}

func (m *mockStorageRepo) setAccountEpoch(tenantID uuid.UUID, accountID string, epoch int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if acc, ok := m.accounts[mockPairKey(tenantID, accountID)]; ok {
		acc.AdmissionEpoch = epoch
	}
}

func (m *mockStorageRepo) setBalanceRemaining(tenantID uuid.UUID, accountID, meterID string, remaining int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if bal, ok := m.balances[mockBalanceKey(tenantID, accountID, meterID)]; ok {
		bal.RemainingAmount = remaining
	}
}

func (m *mockStorageRepo) setMeterOverageLimit(tenantID uuid.UUID, meterID string, limit int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if meter, ok := m.meters[mockPairKey(tenantID, meterID)]; ok {
		meter.OverageLimit = limit
	}
}

func (m *mockStorageRepo) setOnGetAccount(fn func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onGetAccount = fn
}

func (m *mockStorageRepo) setIdempotencyLookupErr(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.idemLookupErr = err
}

func (m *mockStorageRepo) setIdempotencyState(st domain.IdempotencyState, idempotencyKey string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.idemStates[mockPairKey(st.TenantID, idempotencyKey)] = new(st)
}

func (m *mockStorageRepo) LookupIdempotencyState(_ context.Context, tenantID uuid.UUID, _, _, idempotencyKey string) (*domain.IdempotencyState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.idemLookupErr != nil {
		return nil, m.idemLookupErr
	}
	st, ok := m.idemStates[mockPairKey(tenantID, idempotencyKey)]
	if !ok || st == nil {
		return nil, postgres.ErrNotFound
	}
	return new(*st), nil
}

func (m *mockStorageRepo) GetAccount(_ context.Context, tenantID uuid.UUID, accountID string) (*domain.Account, error) {
	m.mu.Lock()
	hook := m.onGetAccount
	m.mu.Unlock()
	if hook != nil {
		hook()
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	acc, ok := m.accounts[mockPairKey(tenantID, accountID)]
	if !ok {
		return nil, postgres.ErrNotFound
	}
	if acc.Status != "" && acc.Status != domain.AccountStatusActive {
		return nil, postgres.ErrAccountInactive
	}
	return new(*acc), nil
}

func (m *mockStorageRepo) GetMeter(_ context.Context, tenantID uuid.UUID, meterID string) (*domain.Meter, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	meter, ok := m.meters[mockPairKey(tenantID, meterID)]
	if !ok {
		return nil, postgres.ErrNotFound
	}
	return new(*meter), nil
}

func (m *mockStorageRepo) GetQuotaBalance(_ context.Context, tenantID uuid.UUID, accountID, meterID string) (*domain.QuotaBalance, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.balances[mockBalanceKey(tenantID, accountID, meterID)]
	if !ok {
		return nil, postgres.ErrNotFound
	}
	return new(*b), nil
}

func (m *mockStorageRepo) RefundQuota(_ context.Context, tenantID uuid.UUID, accountID, meterID string, deltaMicro int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.refundCalls.Add(1)
	if bal, ok := m.balances[mockBalanceKey(tenantID, accountID, meterID)]; ok {
		bal.ConsumedAmount = max(int64(0), bal.ConsumedAmount-deltaMicro)
		bal.RemainingAmount += deltaMicro
	}
	return nil
}

func (m *mockStorageRepo) PessimisticAdmit(ctx context.Context, tenantID uuid.UUID, accountID, meterID string, deltaMicro int64) (*domain.AdmissionResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.admitCalls.Add(1)

	if deltaMicro <= 0 {
		return new(domain.AdmissionResult{
			Admitted: false,
			Degraded: true,
			Reason:   admission.ReasonInvalidRequestedAmount,
		}), nil
	}

	acc, ok := m.accounts[mockPairKey(tenantID, accountID)]
	if !ok {
		return nil, postgres.ErrNotFound
	}
	if acc.Status != "" && acc.Status != domain.AccountStatusActive {
		return nil, postgres.ErrAccountInactive
	}
	meter, ok := m.meters[mockPairKey(tenantID, meterID)]
	if !ok {
		return nil, postgres.ErrNotFound
	}

	balKey := mockBalanceKey(tenantID, accountID, meterID)
	bal, ok := m.balances[balKey]
	if !ok {
		bal = new(domain.QuotaBalance{
			TenantID:  tenantID,
			AccountID: accountID,
			MeterID:   meterID,
		})
		m.balances[balKey] = bal
	}

	idemKey, hasIdem := postgres.IdempotencyKeyFromContext(ctx)
	if hasIdem {
		if st, exists := m.idemStates[mockPairKey(tenantID, idemKey)]; exists && st != nil && (st.WALPersisted || st.HasCommittedRes) {
			return new(domain.AdmissionResult{
				Admitted:     true,
				Degraded:     true,
				Replay:       true,
				EventID:      st.EventID,
				Remaining:    bal.RemainingAmount,
				CurrentEpoch: acc.AdmissionEpoch,
				Reason:       admission.ReasonAdmitted,
			}), nil
		}
	}

	remaining := bal.RemainingAmount
	if remaining < math.MinInt64+deltaMicro {
		return new(domain.AdmissionResult{
			Admitted:     false,
			Remaining:    remaining,
			CurrentEpoch: acc.AdmissionEpoch,
			Degraded:     true,
			Reason:       admission.ReasonQuotaExceeded,
		}), nil
	}
	newRemaining := remaining - deltaMicro
	if (!meter.AllowOverage && newRemaining < 0) ||
		(meter.AllowOverage && newRemaining < meter.OverageLimit) ||
		bal.ConsumedAmount > math.MaxInt64-deltaMicro {
		return new(domain.AdmissionResult{
			Admitted:     false,
			Remaining:    remaining,
			CurrentEpoch: acc.AdmissionEpoch,
			Degraded:     true,
			Reason:       admission.ReasonQuotaExceeded,
		}), nil
	}

	bal.ConsumedAmount += deltaMicro
	bal.RemainingAmount = bal.AllocatedAmount - bal.ConsumedAmount
	acc.AdmissionEpoch++

	var eventID string
	if hasIdem {
		eventID = domain.DeterministicEventUUID(tenantID.String(), accountID, idemKey)
		m.idemStates[mockPairKey(tenantID, idemKey)] = new(domain.IdempotencyState{
			TenantID:           tenantID,
			AccountID:          accountID,
			MeterID:            meterID,
			EventID:            eventID,
			RequestFingerprint: admission.RequestFingerprint(accountID, meterID, deltaMicro),
			Amount:             deltaMicro,
			Remaining:          bal.RemainingAmount,
			CurrentEpoch:       acc.AdmissionEpoch,
			HasCommittedRes:    true,
		})
	}

	return new(domain.AdmissionResult{
		Admitted:     true,
		EventID:      eventID,
		Remaining:    bal.RemainingAmount,
		CurrentEpoch: acc.AdmissionEpoch,
		Degraded:     true,
		Reason:       testReasonAdmittedFallback,
	}), nil
}

type mockRedisData struct {
	balance, overageLimit, epoch int64
	allowOverage                 int
}

type mockIdemData struct {
	state, fingerprint, nonce, eventID string
	remaining, epoch                   int64
	degraded, walPersisted             bool
}

type mockRedisClient struct {
	data                                                   map[string]*mockRedisData
	idemData                                               map[string]*mockIdemData
	evalAdmitFn, evalRefundFn, evalClaimFn, evalFinalizeFn func(keys []string, args ...any) (any, error)
	onRehydrate                                            func(key string, bal, epoch int64)
	mu                                                     sync.Mutex
	available                                              bool
}

func newMockRedisClient() *mockRedisClient {
	return new(mockRedisClient{
		data:      make(map[string]*mockRedisData),
		idemData:  make(map[string]*mockIdemData),
		available: true,
	})
}

func (m *mockRedisClient) setAvailable(available bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.available = available
}

func (m *mockRedisClient) setEntry(key string, entry mockRedisData) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = new(entry)
}

func (m *mockRedisClient) getEntry(key string) (mockRedisData, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry, ok := m.data[key]
	if !ok || entry == nil {
		return mockRedisData{}, false
	}
	return *entry, true
}

func (m *mockRedisClient) setEntryEpoch(key string, epoch int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if entry, ok := m.data[key]; ok {
		entry.epoch = epoch
	}
}

func (m *mockRedisClient) clear() {
	m.mu.Lock()
	defer m.mu.Unlock()
	clear(m.data)
}

func (m *mockRedisClient) setEvalAdmitFn(fn func(keys []string, args ...any) (any, error)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.evalAdmitFn = fn
}

func (m *mockRedisClient) setEvalRefundFn(fn func(keys []string, args ...any) (any, error)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.evalRefundFn = fn
}

func (m *mockRedisClient) setEvalClaimFn(fn func(keys []string, args ...any) (any, error)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.evalClaimFn = fn
}

func (m *mockRedisClient) setEvalFinalizeFn(fn func(keys []string, args ...any) (any, error)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.evalFinalizeFn = fn
}

func (m *mockRedisClient) setOnRehydrate(fn func(key string, bal, epoch int64)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onRehydrate = fn
}

func parseMockInt(val any) (int64, bool) {
	var n int64
	switch v := val.(type) {
	case int64:
		n = v
	case int:
		n = int64(v)
	case int32:
		n = int64(v)
	case string:
		parsed, err := strconv.ParseInt(v, mockDecimalBase, mockInt64BitSize)
		if err != nil {
			return 0, false
		}
		n = parsed
	default:
		return 0, false
	}
	if n >= admission.MaxSafeLuaInt || n <= admission.MinSafeLuaInt {
		return 0, false
	}
	return n, true
}

func (m *mockRedisClient) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	cmd := redis.NewCmd(ctx)

	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.available {
		cmd.SetErr(errMockRedisRefused)
		return cmd
	}

	switch script {
	case admission.AdmitEventScript:
		m.evalAdmit(cmd, keys, args)
	case admission.RehydrateQuotaScript:
		m.evalRehydrate(cmd, keys, args)
	case admission.RefundQuotaScript:
		m.evalRefund(cmd, keys, args)
	case admission.ClaimIdempotencyScript:
		m.evalClaimIdem(cmd, keys, args)
	case admission.FinalizeIdempotencyScript:
		m.evalFinalizeIdem(cmd, keys, args)
	case admission.ReleaseIdempotencyScript:
		m.evalReleaseIdem(cmd, keys, args)
	default:
		cmd.SetErr(errMockUnknownScript)
	}
	return cmd
}

func (m *mockRedisClient) evalAdmit(cmd *redis.Cmd, keys []string, args []any) {
	if m.evalAdmitFn != nil {
		val, err := m.evalAdmitFn(keys, args...)
		if err != nil {
			cmd.SetErr(err)
		} else {
			cmd.SetVal(val)
		}
		return
	}

	if len(keys) == 0 || len(args) < mockAdmitMinArgs {
		cmd.SetVal([]any{mockLuaInvalidAmount, int64(0), int64(0)})
		return
	}

	entry, exists := m.data[keys[0]]
	if !exists || entry.epoch < 0 || entry.epoch >= admission.MaxSafeLuaInt {
		cmd.SetVal([]any{mockLuaEpochMismatch, int64(0), int64(0)})
		return
	}

	expectedEpoch, epochOK := parseMockInt(args[3])
	if !epochOK || expectedEpoch < 0 || entry.epoch != expectedEpoch {
		cmd.SetVal([]any{mockLuaEpochMismatch, int64(0), entry.epoch})
		return
	}

	requested, reqOK := parseMockInt(args[0])
	if !reqOK || requested <= 0 {
		cmd.SetVal([]any{mockLuaInvalidAmount, int64(0), entry.epoch})
		return
	}

	if entry.allowOverage == 0 && (entry.balance < 0 || requested > entry.balance) {
		cmd.SetVal([]any{mockLuaQuotaExceeded, entry.balance, entry.epoch})
		return
	}

	newBalance := entry.balance - requested
	if newBalance >= admission.MaxSafeLuaInt || newBalance <= admission.MinSafeLuaInt {
		if entry.allowOverage == 1 && newBalance <= admission.MinSafeLuaInt {
			cmd.SetVal([]any{mockLuaQuotaExceeded, entry.balance, entry.epoch})
			return
		}
		cmd.SetVal([]any{mockLuaEpochMismatch, int64(0), entry.epoch})
		return
	}

	if entry.allowOverage == 1 && newBalance < entry.overageLimit {
		cmd.SetVal([]any{mockLuaQuotaExceeded, entry.balance, entry.epoch})
		return
	}

	entry.balance = newBalance
	cmd.SetVal([]any{mockLuaAdmitted, newBalance, entry.epoch})
}

func (m *mockRedisClient) evalRehydrate(cmd *redis.Cmd, keys []string, args []any) {
	if len(keys) == 0 || len(args) < mockRehydrateMinArgs {
		cmd.SetVal(mockLuaReject)
		return
	}

	bal, balOK := parseMockInt(args[0])
	ovLimit, ovOK := parseMockInt(args[1])
	allowOv, allowOK := parseMockInt(args[2])
	epoch, epochOK := parseMockInt(args[3])
	if !balOK || !ovOK || ovLimit > 0 || !allowOK || (allowOv != 0 && allowOv != 1) || !epochOK || epoch < 0 {
		cmd.SetVal(mockLuaReject)
		return
	}

	key := keys[0]
	entry, exists := m.data[key]
	existingEpoch := int64(-1)
	if exists && entry.epoch >= 0 && entry.epoch < admission.MaxSafeLuaInt {
		existingEpoch = entry.epoch
	}
	switch {
	case !exists || epoch > existingEpoch:
		m.data[key] = new(mockRedisData{
			balance:      bal,
			overageLimit: ovLimit,
			allowOverage: int(allowOv),
			epoch:        epoch,
		})
		cmd.SetVal(mockLuaOK)
	case epoch == existingEpoch:
		cmd.SetVal(mockLuaOK)
	default:
		cmd.SetVal(mockLuaReject)
	}
	if m.onRehydrate != nil {
		m.onRehydrate(key, bal, epoch)
	}
}

func (m *mockRedisClient) evalRefund(cmd *redis.Cmd, keys []string, args []any) {
	if m.evalRefundFn != nil {
		val, err := m.evalRefundFn(keys, args...)
		if err != nil {
			cmd.SetErr(err)
		} else {
			cmd.SetVal(val)
		}
		return
	}

	if len(keys) == 0 || len(args) < mockRefundMinArgs {
		cmd.SetVal(mockLuaReject)
		return
	}

	refund, refundOK := parseMockInt(args[0])
	if !refundOK || refund <= 0 {
		cmd.SetVal(mockLuaReject)
		return
	}

	expectedEpoch := int64(0)
	if len(args) > mockRefundEpochArgIdx && args[mockRefundEpochArgIdx] != nil && args[mockRefundEpochArgIdx] != "" {
		parsedEpoch, epochOK := parseMockInt(args[mockRefundEpochArgIdx])
		if !epochOK || parsedEpoch < 0 {
			cmd.SetVal(mockLuaReject)
			return
		}
		expectedEpoch = parsedEpoch
	}

	entry, exists := m.data[keys[0]]
	if !exists {
		cmd.SetVal(mockLuaOK)
		return
	}
	if (expectedEpoch > 0 && entry.epoch != expectedEpoch) ||
		entry.balance+refund >= admission.MaxSafeLuaInt ||
		entry.balance+refund <= admission.MinSafeLuaInt {
		cmd.SetVal(mockLuaReject)
		return
	}

	entry.balance += refund
	cmd.SetVal(mockLuaOK)
}

func argString(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func boolToLuaStr(b bool) string {
	if b {
		return "1"
	}
	return "0"
}

func (m *mockRedisClient) evalClaimIdem(cmd *redis.Cmd, keys []string, args []any) {
	if m.evalClaimFn != nil {
		val, err := m.evalClaimFn(keys, args...)
		if err != nil {
			cmd.SetErr(err)
		} else {
			cmd.SetVal(val)
		}
		return
	}
	if len(keys) == 0 || keys[0] == "" || len(args) < 3 {
		cmd.SetVal([]any{"-1", "", "", "", "", "0", "0", "0", "0"})
		return
	}
	fp := argString(args[0])
	nonce := argString(args[1])
	ttlMs, ttlOK := parseMockInt(args[2])
	if fp == "" || nonce == "" || !ttlOK || ttlMs <= 0 {
		cmd.SetVal([]any{"-1", "", "", "", "", "0", "0", "0", "0"})
		return
	}
	entry, exists := m.idemData[keys[0]]
	if !exists {
		m.idemData[keys[0]] = new(mockIdemData{
			state:       admission.IdempotencyStateInProgress,
			fingerprint: fp,
			nonce:       nonce,
		})
		cmd.SetVal([]any{"1", admission.IdempotencyStateInProgress, fp, nonce, "", "0", "0", "0", "0"})
		return
	}
	if entry.fingerprint != "" && entry.fingerprint != fp {
		cmd.SetVal([]any{
			"4", entry.state, entry.fingerprint, entry.nonce, entry.eventID,
			strconv.FormatInt(entry.remaining, mockDecimalBase),
			strconv.FormatInt(entry.epoch, mockDecimalBase),
			boolToLuaStr(entry.degraded),
			boolToLuaStr(entry.walPersisted),
		})
		return
	}
	if entry.state == admission.IdempotencyStateFinalized {
		cmd.SetVal([]any{
			"3", admission.IdempotencyStateFinalized, entry.fingerprint, entry.nonce, entry.eventID,
			strconv.FormatInt(entry.remaining, mockDecimalBase),
			strconv.FormatInt(entry.epoch, mockDecimalBase),
			boolToLuaStr(entry.degraded),
			boolToLuaStr(entry.walPersisted),
		})
		return
	}
	cmd.SetVal([]any{"2", admission.IdempotencyStateInProgress, entry.fingerprint, entry.nonce, "", "0", "0", "0", "0"})
}

func (m *mockRedisClient) evalFinalizeIdem(cmd *redis.Cmd, keys []string, args []any) {
	if m.evalFinalizeFn != nil {
		val, err := m.evalFinalizeFn(keys, args...)
		if err != nil {
			cmd.SetErr(err)
		} else {
			cmd.SetVal(val)
		}
		return
	}
	if len(keys) == 0 || keys[0] == "" || len(args) < 8 {
		cmd.SetVal(mockLuaReject)
		return
	}
	nonce := argString(args[0])
	fp := argString(args[1])
	eventID := argString(args[2])
	ttlMs, ttlOK := parseMockInt(args[7])
	if fp == "" || eventID == "" || !ttlOK || ttlMs <= 0 {
		cmd.SetVal(mockLuaReject)
		return
	}
	if existing, exists := m.idemData[keys[0]]; exists {
		if existing.fingerprint != "" && existing.fingerprint != fp {
			cmd.SetVal(mockLuaReject)
			return
		}
		if existing.state == admission.IdempotencyStateFinalized {
			cmd.SetVal(mockLuaOK)
			return
		}
		if nonce != "" && existing.nonce != "" && existing.nonce != nonce {
			cmd.SetVal(mockLuaReject)
			return
		}
	}
	rem, _ := strconv.ParseInt(argString(args[3]), mockDecimalBase, mockInt64BitSize)
	ep, _ := strconv.ParseInt(argString(args[4]), mockDecimalBase, mockInt64BitSize)
	m.idemData[keys[0]] = new(mockIdemData{
		state:        admission.IdempotencyStateFinalized,
		fingerprint:  fp,
		nonce:        nonce,
		eventID:      eventID,
		remaining:    rem,
		epoch:        ep,
		degraded:     argString(args[5]) == "1",
		walPersisted: argString(args[6]) == "1",
	})
	cmd.SetVal(mockLuaOK)
}

func (m *mockRedisClient) evalReleaseIdem(cmd *redis.Cmd, keys []string, args []any) {
	if len(keys) == 0 || keys[0] == "" || len(args) < 1 {
		cmd.SetVal(mockLuaReject)
		return
	}
	nonce := argString(args[0])
	if nonce == "" {
		cmd.SetVal(mockLuaReject)
		return
	}
	entry, exists := m.idemData[keys[0]]
	if !exists {
		cmd.SetVal(mockLuaOK)
		return
	}
	if entry.state == admission.IdempotencyStateInProgress && entry.nonce == nonce {
		delete(m.idemData, keys[0])
		cmd.SetVal(mockLuaOK)
		return
	}
	cmd.SetVal(mockLuaReject)
}

func (m *mockRedisClient) Del(ctx context.Context, keys ...string) *redis.IntCmd {
	cmd := redis.NewIntCmd(ctx)
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.available {
		cmd.SetErr(errMockRedisRefused)
		return cmd
	}
	var deleted int64
	for _, key := range keys {
		if key != "" {
			if _, ok := m.data[key]; ok {
				delete(m.data, key)
				deleted++
			}
		}
	}
	cmd.SetVal(deleted)
	return cmd
}

func (m *mockRedisClient) EvalSha(ctx context.Context, sha string, keys []string, args ...any) *redis.Cmd {
	switch sha {
	case admitSha:
		return m.Eval(ctx, admission.AdmitEventScript, keys, args...)
	case rehydSha:
		return m.Eval(ctx, admission.RehydrateQuotaScript, keys, args...)
	case refundSha:
		return m.Eval(ctx, admission.RefundQuotaScript, keys, args...)
	case claimSha:
		return m.Eval(ctx, admission.ClaimIdempotencyScript, keys, args...)
	case finalSha:
		return m.Eval(ctx, admission.FinalizeIdempotencyScript, keys, args...)
	case releaseSha:
		return m.Eval(ctx, admission.ReleaseIdempotencyScript, keys, args...)
	default:
		cmd := redis.NewCmd(ctx)
		cmd.SetErr(redis.ErrNoScript)
		return cmd
	}
}

func (m *mockRedisClient) EvalRO(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	return m.Eval(ctx, script, keys, args...)
}

func (m *mockRedisClient) EvalShaRO(ctx context.Context, sha string, keys []string, args ...any) *redis.Cmd {
	return m.EvalSha(ctx, sha, keys, args...)
}

func (m *mockRedisClient) ScriptExists(ctx context.Context, hashes ...string) *redis.BoolSliceCmd {
	cmd := redis.NewBoolSliceCmd(ctx)
	cmd.SetVal(slices.Repeat([]bool{true}, len(hashes)))
	return cmd
}

func (m *mockRedisClient) ScriptLoad(ctx context.Context, script string) *redis.StringCmd {
	cmd := redis.NewStringCmd(ctx)
	cmd.SetVal(redis.NewScript(script).Hash())
	return cmd
}

type mockEngineRehydrator struct {
	rehydrateCount atomic.Int64
}

func (m *mockEngineRehydrator) RehydrateQuota(_ context.Context, _ uuid.UUID, _, _ string) error {
	m.rehydrateCount.Add(1)
	return nil
}

type engineFixture struct {
	engine *admission.RedisEngine
	repo   *mockStorageRepo
	rdb    *mockRedisClient
	cb     *admission.CircuitBreaker
}

type quotaSeed struct {
	AccountID, MeterID                                  string
	Allocated, Consumed, Remaining, OverageLimit, Epoch int64
	TenantID                                            uuid.UUID
	AllowOverage                                        bool
}

func newTestEngine(t testing.TB, cbCfg admission.CircuitBreakerConfig, engCfg admission.EngineConfig) *engineFixture {
	t.Helper()
	repo := newMockStorageRepo()
	rdb := newMockRedisClient()
	cb := admission.NewCircuitBreaker(cbCfg)
	return new(engineFixture{
		engine: admission.NewEngine(rdb, repo, cb, engCfg),
		repo:   repo,
		rdb:    rdb,
		cb:     cb,
	})
}

func newDefaultTestEngine(t testing.TB) *engineFixture {
	t.Helper()
	return newTestEngine(t, admission.CircuitBreakerConfig{
		FailureThreshold: testDefaultCBFailureThreshold,
		ResetTimeout:     testDefaultCBResetTimeout,
	}, admission.EngineConfig{
		Timeout: testDefaultEngineTimeout,
	})
}

func seedQuota(t testing.TB, repo *mockStorageRepo, s quotaSeed) {
	t.Helper()
	repo.mu.Lock()
	defer repo.mu.Unlock()
	repo.accounts[mockPairKey(s.TenantID, s.AccountID)] = new(domain.Account{
		TenantID:       s.TenantID,
		AccountID:      s.AccountID,
		Name:           testAccountNameSynth,
		Currency:       testCurrencySynth,
		Status:         domain.AccountStatusActive,
		AdmissionEpoch: s.Epoch,
	})
	repo.meters[mockPairKey(s.TenantID, s.MeterID)] = new(domain.Meter{
		TenantID:     s.TenantID,
		MeterID:      s.MeterID,
		AllowOverage: s.AllowOverage,
		OverageLimit: s.OverageLimit,
	})
	repo.balances[mockBalanceKey(s.TenantID, s.AccountID, s.MeterID)] = new(domain.QuotaBalance{
		TenantID:        s.TenantID,
		AccountID:       s.AccountID,
		MeterID:         s.MeterID,
		AllocatedAmount: s.Allocated,
		ConsumedAmount:  s.Consumed,
		RemainingAmount: s.Remaining,
	})
}

func mustRehydrateQuota(t testing.TB, engine *admission.RedisEngine, tenantID uuid.UUID, accountID, meterID string) {
	t.Helper()
	if err := engine.RehydrateQuota(t.Context(), tenantID, accountID, meterID); err != nil {
		t.Fatalf("RehydrateQuota failed: %v", err)
	}
}

func seedAndRehydrate(t testing.TB, f *engineFixture, s quotaSeed) string {
	t.Helper()
	seedQuota(t, f.repo, s)
	mustRehydrateQuota(t, f.engine, s.TenantID, s.AccountID, s.MeterID)
	return admission.QuotaKey(s.TenantID, s.AccountID, s.MeterID)
}
