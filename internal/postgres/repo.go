package postgres

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

const (
	defaultAutoWindowDuration   = time.Hour
	defaultAutoWindowGraceSec   = 900
	defaultOutboxClaimLimit     = 100
	defaultReplayListLimit      = 1000
	maxEffectiveAdvanceAttempts = 8
	closerDaemonActor           = "closer_daemon"

	reasonAlreadyAdmitted  = "ALREADY_ADMITTED"
	reasonAdmittedFallback = "ADMITTED_FALLBACK"

	outboxReasonPessimisticAdmit = "PESSIMISTIC_ADMIT"
	outboxReasonQuotaRefund      = "QUOTA_REFUND"
	outboxReasonQuotaTopUp       = "QUOTA_TOPUP"

	sqlTraceParentPrefix = "/* traceparent='"
	sqlTraceParentSuffix = "' */ "

	errMsgNilPool           = "repository database pool is nil"
	errMsgNilTx             = "transaction must not be nil"
	errMsgNilTxCallback     = "transaction callback must not be nil"
	errMsgNilTenant         = "tenant must not be nil"
	errMsgNilUsageEvent     = "usage event must not be nil"
	errMsgNilBillingWindow  = "billing window must not be nil"
	errMsgNilClosedWindow   = "closed window must not be nil"
	errMsgNilLateAdjustment = "late adjustment must not be nil"
	errMsgNilConsumerInbox  = "consumer inbox must not be nil"
	errMsgEmptyMeterID      = "meter ID must not be empty"
	errMsgIdemConflict      = "idempotency key reused with conflicting parameters"
)

var (
	ErrNotFound              = domain.NewError(domain.CodeNotFound, "record not found")
	ErrAlreadyClosed         = errors.New("billing window is already closed or invalid state")
	ErrWindowClosed          = ErrAlreadyClosed
	ErrSerializationConflict = errors.New("postgres serialization conflict")
	ErrAccountInactive       = domain.NewError(domain.CodeAccountInactive, "account is not active")

	_ IdempotencyReplayLookup = (*Repo)(nil)
)

type (
	tenantContextKey         struct{}
	idempotencyKeyContextKey struct{}
)

func annotateSQLWithTraceParent(query, tp string) string {
	if query == "" || tp == "" {
		return query
	}
	if _, _, _, _, err := telemetry.ParseTraceParent(tp); err != nil {
		return query
	}
	return sqlTraceParentPrefix + tp + sqlTraceParentSuffix + query
}

func AnnotateSQL(ctx context.Context, query string) string {
	if ctx == nil || query == "" {
		return query
	}
	return annotateSQLWithTraceParent(query, telemetry.TraceParentFromContext(ctx))
}

func execTraced(ctx context.Context, q querier, sql string, args ...any) (pgconn.CommandTag, error) {
	return q.Exec(ctx, AnnotateSQL(ctx, sql), args...)
}

func queryTraced(ctx context.Context, q querier, sql string, args ...any) (pgx.Rows, error) {
	return q.Query(ctx, AnnotateSQL(ctx, sql), args...)
}

func queryRowTraced(ctx context.Context, q querier, sql string, args ...any) pgx.Row {
	return q.QueryRow(ctx, AnnotateSQL(ctx, sql), args...)
}

func WithIdempotencyKey(ctx context.Context, key string) context.Context {
	return domain.WithIdempotencyKey(ctx, key)
}

func IdempotencyKeyFromContext(ctx context.Context) (string, bool) {
	if key, ok := domain.IdempotencyKeyFromContext(ctx); ok {
		return key, true
	}
	if ctx == nil {
		return "", false
	}
	if k, ok := ctx.Value(idempotencyKeyContextKey{}).(string); ok && k != "" {
		return k, true
	}
	return "", false
}

func TenantIDFromContext(ctx context.Context) (uuid.UUID, bool) {
	if id, ok := ctx.Value(tenantContextKey{}).(uuid.UUID); ok && id != uuid.Nil() {
		return id, true
	}
	return uuid.Nil(), false
}

type Repo struct {
	pool *pgxpool.Pool
}

func NewRepository(pool *pgxpool.Pool) *Repo {
	return new(Repo{pool: pool})
}

func (r *Repo) Pool() *pgxpool.Pool {
	if r == nil {
		return nil
	}
	return r.pool
}

func (r *Repo) ensurePool() error {
	if r == nil || r.pool == nil {
		return errors.New(errMsgNilPool)
	}
	return nil
}

func (r *Repo) BeginSerializableTx(ctx context.Context) (pgx.Tx, error) {
	if err := r.ensurePool(); err != nil {
		return nil, err
	}
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
	if err != nil {
		if IsSerializationConflict(err) {
			return nil, fmt.Errorf("%w: %w", ErrSerializationConflict, err)
		}
		return nil, fmt.Errorf("failed to begin serializable transaction: %w", err)
	}
	return tx, nil
}

func (r *Repo) BindTxSessionContext(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, traceparent string) error {
	if tx == nil {
		return errors.New("transaction must not be nil")
	}
	if traceparent == "" {
		traceparent = telemetry.TraceParentFromContext(ctx)
	}
	if traceparent != "" {
		if _, _, _, _, err := telemetry.ParseTraceParent(traceparent); err != nil {
			traceparent = ""
		}
	}
	if _, err := execTraced(ctx, tx, bindSessionContextSQL, tenantID.String(), traceparent); err != nil {
		return fmt.Errorf("failed to bind session context: %w", err)
	}
	return nil
}

func (r *Repo) WithTenantTx(ctx context.Context, tenantID uuid.UUID, fn func(tx pgx.Tx) error) error {
	if err := r.ensurePool(); err != nil {
		return err
	}
	if fn == nil {
		return errors.New(errMsgNilTxCallback)
	}
	return pgx.BeginTxFunc(ctx, r.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if err := r.BindTxSessionContext(ctx, tx, tenantID, ""); err != nil {
			return err
		}
		return fn(tx)
	})
}

func (r *Repo) WithTenantSerializableTx(ctx context.Context, tenantID uuid.UUID, fn func(tx pgx.Tx) error) error {
	if err := r.ensurePool(); err != nil {
		return err
	}
	if fn == nil {
		return errors.New(errMsgNilTxCallback)
	}
	err := pgx.BeginTxFunc(ctx, r.pool, pgx.TxOptions{IsoLevel: pgx.Serializable}, func(tx pgx.Tx) error {
		if bindErr := r.BindTxSessionContext(ctx, tx, tenantID, ""); bindErr != nil {
			return bindErr
		}
		return fn(tx)
	})
	if err != nil && IsSerializationConflict(err) && !errors.Is(err, ErrSerializationConflict) {
		return fmt.Errorf("%w: %w", ErrSerializationConflict, err)
	}
	return err
}

func (r *Repo) CreateTenant(ctx context.Context, tenant *domain.Tenant) error {
	if tenant == nil {
		return errors.New(errMsgNilTenant)
	}
	return r.WithTenantTx(ctx, tenant.TenantID, func(tx pgx.Tx) error {
		return r.CreateTenantTx(ctx, tx, tenant)
	})
}

type querier interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func (r *Repo) withOptionalTenantTx(ctx context.Context, tenantID uuid.UUID, tx pgx.Tx, fn func(pgx.Tx) error) error {
	if tx != nil {
		return fn(tx)
	}
	return r.WithTenantTx(ctx, tenantID, fn)
}

func (r *Repo) CreateTenantTx(ctx context.Context, tx pgx.Tx, tenant *domain.Tenant) error {
	if tx == nil {
		return errors.New(errMsgNilTx)
	}
	if tenant == nil {
		return errors.New(errMsgNilTenant)
	}
	_, err := execTraced(ctx, tx, createTenantSQL,
		tenant.TenantID,
		tenant.Name,
		string(tenant.Status),
		tenant.CreatedAt,
		tenant.UpdatedAt,
	)
	if err != nil {
		return fmt.Errorf("failed to create tenant: %w", err)
	}
	return nil
}

func (r *Repo) GetAccount(ctx context.Context, tenantID uuid.UUID, accountID string) (*domain.Account, error) {
	var a *domain.Account
	err := r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		var txErr error
		a, txErr = r.GetAccountTx(ctx, tx, tenantID, accountID)
		return txErr
	})
	if err != nil {
		return nil, err
	}
	return a, nil
}

func (r *Repo) GetAccountTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, accountID string) (*domain.Account, error) {
	if tx == nil {
		return nil, errors.New(errMsgNilTx)
	}
	a := new(domain.Account)
	var accStatus, tenantStatus string
	err := queryRowTraced(ctx, tx, getAccountSQL, tenantID, accountID).Scan(
		&a.TenantID,
		&a.AccountID,
		&a.Name,
		&accStatus,
		&a.Currency,
		&a.Metadata,
		&a.AdmissionEpoch,
		&a.CreatedAt,
		&a.UpdatedAt,
		&tenantStatus,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get account: %w", err)
	}
	a.Status = domain.AccountStatus(accStatus)
	if a.Status != domain.AccountStatusActive || tenantStatus != string(domain.TenantStatusActive) {
		return nil, ErrAccountInactive
	}
	return a, nil
}

func (r *Repo) GetMeter(ctx context.Context, tenantID uuid.UUID, meterID string) (*domain.Meter, error) {
	var m *domain.Meter
	err := r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		var txErr error
		m, txErr = r.GetMeterTx(ctx, tx, tenantID, meterID)
		return txErr
	})
	if err != nil {
		return nil, err
	}
	return m, nil
}

func (r *Repo) GetMeterTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, meterID string) (*domain.Meter, error) {
	if tx == nil {
		return nil, errors.New(errMsgNilTx)
	}
	m := new(domain.Meter)
	var name *string
	var resetFreq string
	err := queryRowTraced(ctx, tx, getMeterSQL, tenantID, meterID).Scan(
		&m.TenantID,
		&m.MeterID,
		&name,
		&m.Unit,
		&resetFreq,
		&m.AllowOverage,
		&m.OverageLimit,
		&m.CreatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get meter: %w", err)
	}
	if name != nil {
		m.Name = *name
	}
	m.ResetFrequency = domain.ResetFrequency(resetFreq)
	return m, nil
}

func (r *Repo) GetQuotaBalance(ctx context.Context, tenantID uuid.UUID, accountID, meterID string) (*domain.QuotaBalance, error) {
	var qb *domain.QuotaBalance
	err := r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		var txErr error
		qb, txErr = r.GetQuotaBalanceTx(ctx, tx, tenantID, accountID, meterID)
		return txErr
	})
	if err != nil {
		return nil, err
	}
	return qb, nil
}

func (r *Repo) GetQuotaBalanceTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, accountID, meterID string) (*domain.QuotaBalance, error) {
	if tx == nil {
		return nil, errors.New(errMsgNilTx)
	}
	qb := new(domain.QuotaBalance)
	err := queryRowTraced(ctx, tx, getQuotaBalanceSQL, tenantID, accountID, meterID).Scan(
		&qb.TenantID,
		&qb.AccountID,
		&qb.MeterID,
		&qb.AllocatedAmount,
		&qb.ConsumedAmount,
		&qb.RemainingAmount,
		&qb.Version,
		&qb.LastReconciledAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get quota balance: %w", err)
	}
	return qb, nil
}

func (r *Repo) IncrementQuotaConsumed(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, accountID, meterID string, amount int64) error {
	return r.withOptionalTenantTx(ctx, tenantID, tx, func(scopedTx pgx.Tx) error {
		return r.incrementQuotaConsumedWithTx(ctx, scopedTx, tenantID, accountID, meterID, amount)
	})
}

func (r *Repo) incrementQuotaConsumedWithTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, accountID, meterID string, amount int64) error {
	if amount <= 0 {
		return domain.ErrNonPositiveAmount
	}
	cmdTag, err := execTraced(ctx, tx, incrementQuotaConsumedSQL, tenantID, accountID, meterID, amount)
	if err != nil {
		return fmt.Errorf("increment quota consumed: %w", err)
	}
	if cmdTag.RowsAffected() == 0 {
		return fmt.Errorf("quota balance record not found for tenant=%s account=%s meter=%s: %w", tenantID, accountID, meterID, ErrNotFound)
	}
	return nil
}

func (r *Repo) PessimisticAdmit(ctx context.Context, tenantID uuid.UUID, accountID string, meterID string, deltaMicro int64) (*domain.AdmissionResult, error) {
	var result *domain.AdmissionResult
	err := r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		var txErr error
		result, txErr = r.PessimisticAdmitTx(ctx, tx, tenantID, accountID, meterID, deltaMicro)
		return txErr
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

type admissionLockState struct {
	currentEpoch, overageLimit, consumed, remaining int64
	allowOverage                                    bool
}

func (r *Repo) lockAdmissionContextTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, accountID, meterID string) (admissionLockState, error) {
	var state admissionLockState
	var accStatus, tenantStatus string
	err := queryRowTraced(ctx, tx, pessimisticLockAccountSQL, tenantID, accountID).Scan(&state.currentEpoch, &accStatus, &tenantStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return state, fmt.Errorf("account not found: %w", ErrNotFound)
	}
	if err != nil {
		return state, fmt.Errorf("failed locking account for admission: %w", err)
	}
	if accStatus != string(domain.AccountStatusActive) || tenantStatus != string(domain.TenantStatusActive) {
		return state, ErrAccountInactive
	}

	err = queryRowTraced(ctx, tx, pessimisticGetMeterSQL, tenantID, meterID).Scan(&state.allowOverage, &state.overageLimit)
	if errors.Is(err, pgx.ErrNoRows) {
		return state, fmt.Errorf("meter not found: %w", ErrNotFound)
	}
	if err != nil {
		return state, fmt.Errorf("failed querying meter policy: %w", err)
	}

	err = queryRowTraced(ctx, tx, pessimisticLockBalanceSQL, tenantID, accountID, meterID).Scan(&state.consumed, &state.remaining)
	if errors.Is(err, pgx.ErrNoRows) {
		if _, initErr := execTraced(ctx, tx, pessimisticInitBalanceSQL, tenantID, accountID, meterID); initErr != nil {
			return state, fmt.Errorf("failed initializing quota balance: %w", initErr)
		}
		err = queryRowTraced(ctx, tx, pessimisticLockBalanceSQL, tenantID, accountID, meterID).Scan(&state.consumed, &state.remaining)
		if err != nil {
			return state, fmt.Errorf("failed locking initialized quota balance: %w", err)
		}
	} else if err != nil {
		return state, fmt.Errorf("failed locking quota balance: %w", err)
	}
	return state, nil
}

func (r *Repo) checkPessimisticIdempotencyTx(
	ctx context.Context,
	tx pgx.Tx,
	tenantID uuid.UUID,
	accountID, meterID, idemKey string,
	deltaMicro int64,
	state admissionLockState,
) (*domain.AdmissionResult, string, error) {
	var existingEventID, existingAccountID, existingMeterID string
	var existingAmount int64
	uErr := queryRowTraced(ctx, tx, pessimisticCheckUsageEventSQL, tenantID, idemKey).Scan(&existingEventID, &existingAccountID, &existingMeterID, &existingAmount)
	if uErr == nil && existingEventID != "" {
		if existingAccountID != accountID || existingMeterID != meterID || existingAmount != deltaMicro {
			return nil, "", domain.NewError(domain.CodeDuplicateEvent, errMsgIdemConflict)
		}
		return new(domain.AdmissionResult{
			Admitted:     true,
			Degraded:     true,
			Replay:       true,
			EventID:      existingEventID,
			Remaining:    state.remaining,
			CurrentEpoch: state.currentEpoch,
			Reason:       reasonAlreadyAdmitted,
		}), "", nil
	}
	if uErr != nil && !errors.Is(uErr, pgx.ErrNoRows) {
		return nil, "", fmt.Errorf("failed checking existing usage event idempotency: %w", uErr)
	}

	tenantStr := tenantID.String()
	reservationID := domain.ScopedFingerprint(tenantStr, idemKey)
	var resAccountID, resMeterID, resStatus string
	var resAmount int64
	rErr := queryRowTraced(ctx, tx, pessimisticLockReservationSQL, tenantID, reservationID).Scan(&resAccountID, &resMeterID, &resAmount, &resStatus)
	if rErr == nil && (resStatus == string(domain.ReservationStatusCommitted) || resStatus == string(domain.ReservationStatusSettled)) {
		if resAccountID != accountID || resMeterID != meterID || resAmount != deltaMicro {
			return nil, "", domain.NewError(domain.CodeDuplicateEvent, errMsgIdemConflict)
		}
		return new(domain.AdmissionResult{
			Admitted:     true,
			Degraded:     true,
			Replay:       true,
			EventID:      domain.DeterministicEventUUID(tenantStr, accountID, idemKey),
			Remaining:    state.remaining,
			CurrentEpoch: state.currentEpoch,
			Reason:       reasonAlreadyAdmitted,
		}), reservationID, nil
	}
	if rErr != nil && !errors.Is(rErr, pgx.ErrNoRows) {
		return nil, "", fmt.Errorf("failed checking reservation idempotency: %w", rErr)
	}
	return nil, reservationID, nil
}

func (r *Repo) PessimisticAdmitTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, accountID string, meterID string, deltaMicro int64) (*domain.AdmissionResult, error) {
	if tx == nil {
		return nil, errors.New(errMsgNilTx)
	}
	if deltaMicro <= 0 {
		return new(domain.AdmissionResult{
			Admitted:     false,
			Remaining:    0,
			CurrentEpoch: 0,
			Degraded:     true,
			Reason:       domain.ReasonInvalidAmount,
		}), nil
	}

	state, lockErr := r.lockAdmissionContextTx(ctx, tx, tenantID, accountID, meterID)
	if lockErr != nil {
		return nil, lockErr
	}

	idemKey, hasIdem := IdempotencyKeyFromContext(ctx)
	var reservationID string
	if hasIdem {
		replayRes, resID, idemErr := r.checkPessimisticIdempotencyTx(ctx, tx, tenantID, accountID, meterID, idemKey, deltaMicro, state)
		if idemErr != nil {
			return nil, idemErr
		}
		if replayRes != nil {
			return replayRes, nil
		}
		reservationID = resID
	}

	if state.remaining < math.MinInt64+deltaMicro {
		return new(domain.AdmissionResult{
			Admitted:     false,
			Remaining:    state.remaining,
			CurrentEpoch: state.currentEpoch,
			Degraded:     true,
			Reason:       domain.ReasonQuotaExceeded,
		}), nil
	}

	newRemaining := state.remaining - deltaMicro
	for _, check := range [...]struct {
		reason string
		bad    bool
	}{
		{bad: !state.allowOverage && newRemaining < 0, reason: domain.ReasonQuotaExceeded},
		{bad: state.allowOverage && newRemaining < state.overageLimit, reason: domain.ReasonQuotaExceeded},
		{bad: state.consumed > math.MaxInt64-deltaMicro, reason: domain.ReasonConsumedOverflow},
	} {
		if check.bad {
			return new(domain.AdmissionResult{
				Admitted:     false,
				Remaining:    state.remaining,
				CurrentEpoch: state.currentEpoch,
				Degraded:     true,
				Reason:       check.reason,
			}), nil
		}
	}

	if _, incErr := execTraced(ctx, tx, incrementQuotaConsumedSQL, tenantID, accountID, meterID, deltaMicro); incErr != nil {
		return nil, fmt.Errorf("failed updating consumed quota: %w", incErr)
	}

	var newEpoch int64
	if epochErr := queryRowTraced(ctx, tx, bumpAdmissionEpochSQL, tenantID, accountID).Scan(&newEpoch); epochErr != nil {
		return nil, fmt.Errorf("failed bumping admission epoch: %w", epochErr)
	}

	if _, outErr := execTraced(ctx, tx, enqueueInvalidationOutboxSQL, tenantID, accountID, meterID, outboxReasonPessimisticAdmit, newEpoch); outErr != nil {
		return nil, fmt.Errorf("failed enqueuing invalidation outbox: %w", outErr)
	}

	var eventID string
	if hasIdem {
		if _, resErr := execTraced(ctx, tx, pessimisticUpsertReservationSQL, tenantID, reservationID, accountID, meterID, deltaMicro); resErr != nil {
			return nil, fmt.Errorf("failed recording admission reservation: %w", resErr)
		}
		eventID = domain.DeterministicEventUUID(tenantID.String(), accountID, idemKey)
	}

	return new(domain.AdmissionResult{
		Admitted:     true,
		EventID:      eventID,
		Remaining:    newRemaining,
		CurrentEpoch: newEpoch,
		Degraded:     true,
		Reason:       reasonAdmittedFallback,
	}), nil
}

func (r *Repo) SettleCommittedReservationTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, accountID, idempotencyKey string) (bool, error) {
	if tx == nil {
		return false, errors.New(errMsgNilTx)
	}
	if idempotencyKey == "" {
		return false, nil
	}
	reservationID := domain.ScopedFingerprint(tenantID.String(), idempotencyKey)
	cmdTag, err := execTraced(ctx, tx, settleCommittedReservationSQL, tenantID, reservationID, accountID)
	if err != nil {
		return false, fmt.Errorf("failed settling committed reservation: %w", err)
	}
	return cmdTag.RowsAffected() == 1, nil
}

func (r *Repo) LookupIdempotencyState(ctx context.Context, tenantID uuid.UUID, accountID, meterID, idempotencyKey string) (*domain.IdempotencyState, error) {
	if err := r.ensurePool(); err != nil {
		return nil, err
	}
	if idempotencyKey == "" {
		return nil, ErrNotFound
	}
	tenantStr := tenantID.String()
	reservationID := domain.ScopedFingerprint(tenantStr, idempotencyKey)

	var state *domain.IdempotencyState
	err := r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		st := new(domain.IdempotencyState{
			TenantID:  tenantID,
			AccountID: accountID,
			MeterID:   meterID,
		})

		var evID, evAccountID, evMeter string
		var evAmount int64
		uErr := queryRowTraced(ctx, tx, lookupIdempotencyUsageEventSQL, tenantID, idempotencyKey).Scan(&evID, &evAccountID, &evMeter, &evAmount)
		switch {
		case uErr == nil:
			st.WALPersisted = true
			st.EventID = evID
			st.AccountID = evAccountID
			st.MeterID = evMeter
			st.Amount = evAmount
		case !errors.Is(uErr, pgx.ErrNoRows):
			return fmt.Errorf("failed probing usage event idempotency: %w", uErr)
		}

		var resAccountID, resMeter, resStatus string
		var resAmount int64
		rErr := queryRowTraced(ctx, tx, lookupIdempotencyReservationSQL, tenantID, reservationID).Scan(&resAccountID, &resMeter, &resAmount, &resStatus)
		switch {
		case rErr == nil:
			st.HasCommittedRes = resStatus == string(domain.ReservationStatusCommitted)
			if !st.WALPersisted {
				st.EventID = domain.DeterministicEventUUID(tenantStr, resAccountID, idempotencyKey)
				st.AccountID = resAccountID
				st.MeterID = resMeter
				st.Amount = resAmount
			}
		case !errors.Is(rErr, pgx.ErrNoRows):
			return fmt.Errorf("failed probing reservation idempotency: %w", rErr)
		}

		if !st.WALPersisted && rErr != nil {
			return ErrNotFound
		}

		queryAccount := st.AccountID
		if queryAccount == "" {
			queryAccount = accountID
		}
		queryMeter := st.MeterID
		if queryMeter == "" {
			queryMeter = meterID
		}
		if sErr := queryRowTraced(ctx, tx, lookupIdempotencyStateSQL, tenantID, queryAccount, queryMeter).Scan(&st.Remaining, &st.CurrentEpoch); sErr != nil {
			return fmt.Errorf("failed reading account state for idempotency: %w", sErr)
		}
		st.RequestFingerprint = domain.RequestFingerprint(st.AccountID, st.MeterID, st.Amount)
		state = st
		return nil
	})
	if err != nil {
		return nil, err
	}
	return state, nil
}

func (r *Repo) LookupIdempotencyReplay(ctx context.Context, tenantID uuid.UUID, accountID, meterID, idempotencyKey string) (*domain.AdmissionResult, error) {
	if r == nil || r.pool == nil || idempotencyKey == "" {
		return nil, nil
	}
	st, err := r.LookupIdempotencyState(ctx, tenantID, accountID, meterID, idempotencyKey)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if (accountID != "" && st.AccountID != accountID) || (meterID != "" && st.MeterID != meterID) {
		return nil, domain.NewError(domain.CodeDuplicateEvent, errMsgIdemConflict)
	}
	if !st.WALPersisted {
		return nil, nil
	}
	return new(domain.AdmissionResult{
		Admitted:     true,
		Replay:       true,
		EventID:      st.EventID,
		Remaining:    st.Remaining,
		CurrentEpoch: st.CurrentEpoch,
		Reason:       reasonAlreadyAdmitted,
	}), nil
}

func (r *Repo) RefundQuota(ctx context.Context, tenantID uuid.UUID, accountID string, meterID string, deltaMicro int64) error {
	return r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		return r.RefundQuotaTx(ctx, tx, tenantID, accountID, meterID, deltaMicro)
	})
}

func (r *Repo) RefundQuotaTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, accountID string, meterID string, deltaMicro int64) error {
	if tx == nil {
		return errors.New(errMsgNilTx)
	}
	if deltaMicro <= 0 {
		return nil
	}
	if idemKey, hasIdem := IdempotencyKeyFromContext(ctx); hasIdem {
		reservationID := domain.ScopedFingerprint(tenantID.String(), idemKey)
		cmdTag, rErr := execTraced(ctx, tx, refundReleaseReservationSQL, tenantID, reservationID, accountID)
		if rErr != nil {
			return fmt.Errorf("failed releasing reservation on refund: %w", rErr)
		}
		if cmdTag.RowsAffected() == 0 {
			return nil
		}
	}
	if _, err := execTraced(ctx, tx, refundQuotaBalanceSQL, tenantID, accountID, meterID, deltaMicro); err != nil {
		return fmt.Errorf("failed refunding quota balance: %w", err)
	}
	var epoch int64
	if eErr := queryRowTraced(ctx, tx, bumpAdmissionEpochSQL, tenantID, accountID).Scan(&epoch); eErr == nil {
		if _, outErr := execTraced(ctx, tx, enqueueInvalidationOutboxSQL, tenantID, accountID, meterID, outboxReasonQuotaRefund, epoch); outErr != nil {
			return fmt.Errorf("failed enqueuing refund invalidation outbox: %w", outErr)
		}
	}
	return nil
}

func (r *Repo) TopUpQuota(ctx context.Context, tenantID uuid.UUID, accountID, meterID string, deltaMicro int64) (*domain.QuotaBalance, int64, error) {
	if deltaMicro <= 0 {
		return nil, 0, domain.ErrNonPositiveAmount
	}
	var qb *domain.QuotaBalance
	var newEpoch int64
	err := r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		var curEpoch int64
		var accStatus, tenantStatus string
		lErr := queryRowTraced(ctx, tx, pessimisticLockAccountSQL, tenantID, accountID).Scan(&curEpoch, &accStatus, &tenantStatus)
		if errors.Is(lErr, pgx.ErrNoRows) {
			return fmt.Errorf("account not found: %w", ErrNotFound)
		}
		if lErr != nil {
			return fmt.Errorf("failed locking account for topup: %w", lErr)
		}
		if accStatus != string(domain.AccountStatusActive) || tenantStatus != string(domain.TenantStatusActive) {
			return ErrAccountInactive
		}

		if _, mErr := r.GetMeterTx(ctx, tx, tenantID, meterID); mErr != nil {
			return mErr
		}

		existingQB, qbErr := r.GetQuotaBalanceTx(ctx, tx, tenantID, accountID, meterID)
		if qbErr != nil && !errors.Is(qbErr, ErrNotFound) {
			return qbErr
		}
		if existingQB != nil && existingQB.AllocatedAmount > math.MaxInt64-deltaMicro {
			return domain.ErrAmountOverflow
		}

		resQB := new(domain.QuotaBalance)
		if scanErr := queryRowTraced(ctx, tx, topUpQuotaBalanceSQL, tenantID, accountID, meterID, deltaMicro).Scan(
			&resQB.TenantID,
			&resQB.AccountID,
			&resQB.MeterID,
			&resQB.AllocatedAmount,
			&resQB.ConsumedAmount,
			&resQB.RemainingAmount,
			&resQB.Version,
			&resQB.LastReconciledAt,
		); scanErr != nil {
			return fmt.Errorf("failed topping up quota balance: %w", scanErr)
		}

		if epochErr := queryRowTraced(ctx, tx, bumpAdmissionEpochSQL, tenantID, accountID).Scan(&newEpoch); epochErr != nil {
			return fmt.Errorf("failed bumping admission epoch on topup: %w", epochErr)
		}
		if _, outErr := execTraced(ctx, tx, enqueueInvalidationOutboxSQL, tenantID, accountID, meterID, outboxReasonQuotaTopUp, newEpoch); outErr != nil {
			return fmt.Errorf("failed enqueuing topup invalidation outbox: %w", outErr)
		}
		qb = resQB
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return qb, newEpoch, nil
}

func (r *Repo) GetAccountBalance(ctx context.Context, tenantID uuid.UUID, accountID, meterID string) (*domain.QuotaBalance, int64, error) {
	var qb *domain.QuotaBalance
	var epoch int64
	err := r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		acc, accErr := r.GetAccountTx(ctx, tx, tenantID, accountID)
		if accErr != nil {
			return accErr
		}
		bal, balErr := r.GetQuotaBalanceTx(ctx, tx, tenantID, accountID, meterID)
		if balErr != nil {
			return balErr
		}
		qb = bal
		epoch = acc.AdmissionEpoch
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return qb, epoch, nil
}

func (r *Repo) claimPendingForTenant(ctx context.Context, tenantID uuid.UUID, limit int) ([]domain.InvalidationOutboxEntry, error) {
	var entries []domain.InvalidationOutboxEntry
	err := r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		rows, qErr := queryTraced(ctx, tx, claimPendingInvalidationsSQL, tenantID, limit)
		if qErr != nil {
			return fmt.Errorf("failed querying pending invalidations: %w", qErr)
		}
		collected, collectErr := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.InvalidationOutboxEntry, error) {
			var e domain.InvalidationOutboxEntry
			scanErr := row.Scan(&e.OutboxID, &e.TenantID, &e.AccountID, &e.MeterID, &e.Reason, &e.TargetEpoch, &e.Attempts, &e.CreatedAt)
			return e, scanErr
		})
		if collectErr != nil {
			return fmt.Errorf("failed scanning invalidation outbox row: %w", collectErr)
		}
		entries = collected
		return nil
	})
	return entries, err
}

func (r *Repo) ClaimPendingInvalidations(ctx context.Context, limit int) ([]domain.InvalidationOutboxEntry, error) {
	if err := r.ensurePool(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = defaultOutboxClaimLimit
	}
	if tenantID, ok := TenantIDFromContext(ctx); ok {
		return r.claimPendingForTenant(ctx, tenantID, limit)
	}

	tenants, err := r.GetActiveTenants(ctx)
	if err != nil {
		return nil, err
	}
	if len(tenants) == 0 {
		return nil, nil
	}

	var all []domain.InvalidationOutboxEntry
	for _, t := range tenants {
		remaining := limit - len(all)
		if remaining <= 0 {
			break
		}
		entries, cErr := r.claimPendingForTenant(ctx, t, remaining)
		if cErr != nil {
			return nil, cErr
		}
		all = append(all, entries...)
	}
	return all, nil
}

func (r *Repo) MarkInvalidationProcessed(ctx context.Context, tenantID, outboxID uuid.UUID) error {
	return r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		cmdTag, err := execTraced(ctx, tx, markInvalidationProcessedSQL, tenantID, outboxID)
		if err != nil {
			return fmt.Errorf("failed marking invalidation outbox processed: %w", err)
		}
		if cmdTag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (r *Repo) RecordInvalidationFailure(ctx context.Context, tenantID, outboxID uuid.UUID, errMsg string) error {
	return r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		cmdTag, err := execTraced(ctx, tx, recordInvalidationFailureSQL, tenantID, outboxID, errMsg)
		if err != nil {
			return fmt.Errorf("failed recording invalidation outbox failure: %w", err)
		}
		if cmdTag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (r *Repo) InsertUsageEvent(ctx context.Context, tx pgx.Tx, event *domain.UsageEvent) (bool, error) {
	if event == nil {
		return false, errors.New(errMsgNilUsageEvent)
	}
	var inserted bool
	err := r.withOptionalTenantTx(ctx, event.TenantID, tx, func(scopedTx pgx.Tx) error {
		var txErr error
		inserted, txErr = r.insertUsageEventWithTx(ctx, scopedTx, event)
		return txErr
	})
	if err != nil {
		return false, err
	}
	return inserted, nil
}

func (r *Repo) RecordUsageEvent(ctx context.Context, tx pgx.Tx, event *domain.UsageEvent) error {
	_, err := r.InsertUsageEvent(ctx, tx, event)
	return err
}

func (r *Repo) insertUsageEventWithTx(ctx context.Context, tx pgx.Tx, event *domain.UsageEvent) (bool, error) {
	var returnedID string
	err := queryRowTraced(ctx, tx, insertUsageEventSQL,
		event.TenantID,
		event.EventID,
		event.AccountID,
		event.MeterID,
		event.Amount,
		event.IdempotencyKey,
		event.EventTime,
		event.ArrivalTime,
		event.TargetWindowID,
		event.TraceContext,
		string(event.Status),
		event.Metadata,
	).Scan(&returnedID)

	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		if IsWindowClosedError(err) && !errors.Is(err, ErrWindowClosed) {
			return false, fmt.Errorf("%w: %w", ErrWindowClosed, err)
		}
		return false, fmt.Errorf("failed to insert usage event: %w", err)
	}
	return true, nil
}

func (r *Repo) CreateBillingWindow(ctx context.Context, window *domain.BillingWindow) error {
	if window == nil {
		return errors.New(errMsgNilBillingWindow)
	}
	return r.WithTenantTx(ctx, window.TenantID, func(tx pgx.Tx) error {
		return r.CreateBillingWindowTx(ctx, tx, window)
	})
}

func (r *Repo) CreateBillingWindowTx(ctx context.Context, tx pgx.Tx, window *domain.BillingWindow) error {
	if tx == nil {
		return errors.New(errMsgNilTx)
	}
	if window == nil {
		return errors.New(errMsgNilBillingWindow)
	}
	_, err := execTraced(ctx, tx, createBillingWindowSQL,
		window.TenantID,
		window.WindowID,
		window.MeterID,
		window.StartTime,
		window.EndTime,
		window.WatermarkTime,
		window.GracePeriodSeconds,
		string(window.Status),
		window.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("failed to create billing window: %w", err)
	}
	return nil
}

func scanBillingWindow(row pgx.Row) (*domain.BillingWindow, error) {
	w := new(domain.BillingWindow)
	var status string
	var closedAt *time.Time
	if err := row.Scan(
		&w.TenantID,
		&w.WindowID,
		&w.MeterID,
		&w.StartTime,
		&w.EndTime,
		&w.WatermarkTime,
		&w.GracePeriodSeconds,
		&status,
		&w.CreatedAt,
		&closedAt,
	); err != nil {
		return nil, err
	}
	w.Status = domain.WindowState(status)
	w.ClosedAt = closedAt
	return w, nil
}

func collectBillingWindows(rows pgx.Rows) ([]*domain.BillingWindow, error) {
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*domain.BillingWindow, error) {
		return scanBillingWindow(row)
	})
}

func (r *Repo) GetBillingWindow(ctx context.Context, tenantID uuid.UUID, windowID string) (*domain.BillingWindow, error) {
	var bw *domain.BillingWindow
	err := r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		var txErr error
		bw, txErr = r.GetWindowByIDTx(ctx, tx, tenantID, windowID)
		return txErr
	})
	if err != nil {
		return nil, err
	}
	return bw, nil
}

func (r *Repo) GetWindowByIDTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, windowID string) (*domain.BillingWindow, error) {
	if tx == nil {
		return nil, errors.New(errMsgNilTx)
	}
	w, err := scanBillingWindow(queryRowTraced(ctx, tx, getBillingWindowSQL, tenantID, windowID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get billing window: %w", err)
	}
	return w, nil
}

func (r *Repo) GetWindowByIDForShareTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, windowID string) (*domain.BillingWindow, error) {
	if tx == nil {
		return nil, errors.New(errMsgNilTx)
	}
	w, err := scanBillingWindow(queryRowTraced(ctx, tx, getBillingWindowForShareSQL, tenantID, windowID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to lock billing window for share: %w", err)
	}
	return w, nil
}

func (r *Repo) GetActiveWindowTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, meterID string, eventTime time.Time) (*domain.BillingWindow, error) {
	if tx == nil {
		return nil, errors.New(errMsgNilTx)
	}
	if meterID == "" {
		return nil, errors.New(errMsgEmptyMeterID)
	}
	w, err := scanBillingWindow(queryRowTraced(ctx, tx, getActiveWindowSQL, tenantID, meterID, eventTime))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get active billing window: %w", err)
	}
	return w, nil
}

func (r *Repo) ResolveWindowForEventTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, meterID string, eventTime time.Time) (*domain.BillingWindow, error) {
	if tx == nil {
		return nil, errors.New(errMsgNilTx)
	}
	if meterID == "" {
		return nil, errors.New(errMsgEmptyMeterID)
	}
	w, err := scanBillingWindow(queryRowTraced(ctx, tx, resolveWindowExactMeterSQL, tenantID, meterID, eventTime))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed resolving meter billing window: %w", err)
	}
	return w, nil
}

func (r *Repo) EnsureOpenWindowTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, meterID string, startTime, endTime, watermarkTime time.Time, gracePeriodSec int32) (*domain.BillingWindow, error) {
	if tx == nil {
		return nil, errors.New(errMsgNilTx)
	}
	if meterID == "" {
		return nil, errors.New(errMsgEmptyMeterID)
	}
	existing, err := r.ResolveWindowForEventTx(ctx, tx, tenantID, meterID, startTime)
	if err == nil && (existing.Status == domain.WindowStateOpen || existing.Status == domain.WindowStatePendingClose) {
		return existing, nil
	}
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, err
	}

	if gracePeriodSec < 0 {
		gracePeriodSec = defaultAutoWindowGraceSec
	}
	winID := domain.CanonicalWindowID(meterID, startTime)
	if _, pErr := execTraced(ctx, tx, provisionOpenBillingWindowSQL,
		tenantID, winID, meterID, startTime.UTC(), endTime.UTC(), watermarkTime.UTC(), gracePeriodSec,
	); pErr != nil {
		return nil, fmt.Errorf("failed provisioning open billing window: %w", pErr)
	}
	return r.GetWindowByIDForShareTx(ctx, tx, tenantID, winID)
}

func (r *Repo) EnsureEffectiveOpenWindowTx(ctx context.Context, tx pgx.Tx, closedWin *domain.BillingWindow, now time.Time) (*domain.BillingWindow, error) {
	if tx == nil {
		return nil, errors.New(errMsgNilTx)
	}
	if closedWin == nil {
		return nil, errors.New(errMsgNilClosedWindow)
	}

	w, err := scanBillingWindow(queryRowTraced(ctx, tx, findEffectiveOpenWindowSQL, closedWin.TenantID, closedWin.WindowID, closedWin.MeterID, closedWin.EndTime, now))
	if err == nil {
		return w, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("failed searching effective open window: %w", err)
	}

	graceSec := closedWin.GracePeriodSeconds
	if graceSec < 0 {
		graceSec = defaultAutoWindowGraceSec
	}

	var freq domain.ResetFrequency
	if meter, mErr := r.GetMeterTx(ctx, tx, closedWin.TenantID, closedWin.MeterID); mErr == nil && meter != nil {
		freq = meter.ResetFrequency
	}

	dur := closedWin.EndTime.Sub(closedWin.StartTime)
	if dur <= 0 {
		dur = defaultAutoWindowDuration
	}

	target := now.UTC()
	if target.Before(closedWin.EndTime.UTC()) {
		target = closedWin.EndTime.UTC()
	}

	for attempt := range maxEffectiveAdvanceAttempts {
		var nextStart, nextEnd time.Time
		if freq != "" && freq != domain.ResetFrequencyNone {
			iv, ivErr := domain.AdvanceWindowBounds(closedWin.EndTime, target, freq)
			if ivErr == nil {
				nextStart = iv.Start
				nextEnd = iv.End
			}
		}
		if nextStart.IsZero() {
			steps := max(int64(target.Sub(closedWin.EndTime.UTC())/dur), 0)
			nextStart = closedWin.EndTime.UTC().Add(time.Duration(steps) * dur)
			nextEnd = nextStart.Add(dur)
		}
		if attempt > 0 && !nextStart.After(closedWin.EndTime.UTC()) {
			nextStart = target
			nextEnd = nextStart.Add(dur)
		}

		nextWatermark := nextEnd.Add(time.Duration(graceSec) * time.Second)
		nextWinID := domain.CanonicalWindowID(closedWin.MeterID, nextStart)
		if nextWinID == closedWin.WindowID {
			target = nextEnd
			continue
		}

		if _, pErr := execTraced(ctx, tx, provisionOpenBillingWindowSQL,
			closedWin.TenantID, nextWinID, closedWin.MeterID, nextStart, nextEnd, nextWatermark, graceSec,
		); pErr != nil {
			return nil, fmt.Errorf("failed provisioning effective open billing window: %w", pErr)
		}

		provisioned, gErr := r.GetWindowByIDForShareTx(ctx, tx, closedWin.TenantID, nextWinID)
		if gErr != nil {
			return nil, fmt.Errorf("failed reading provisioned billing window %s: %w", nextWinID, gErr)
		}
		if provisioned.Status == domain.WindowStateOpen || provisioned.Status == domain.WindowStatePendingClose {
			return provisioned, nil
		}
		target = provisioned.EndTime.UTC()
	}

	return nil, fmt.Errorf("failed to provision open effective window after %d attempts", maxEffectiveAdvanceAttempts)
}

func (r *Repo) GetActiveWindow(ctx context.Context, tenantID uuid.UUID, meterID string, eventTime time.Time) (*domain.BillingWindow, error) {
	var bw *domain.BillingWindow
	err := r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		var txErr error
		bw, txErr = r.GetActiveWindowTx(ctx, tx, tenantID, meterID, eventTime)
		return txErr
	})
	if err != nil {
		return nil, err
	}
	return bw, nil
}

func (r *Repo) GetWindowSeal(ctx context.Context, tenantID uuid.UUID, windowID string) (*domain.WindowSeal, error) {
	var seal *domain.WindowSeal
	err := r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		ws := new(domain.WindowSeal)
		scanErr := queryRowTraced(ctx, tx, getWindowSealSQL, tenantID, windowID).Scan(
			&ws.TenantID,
			&ws.WindowID,
			&ws.MeterID,
			&ws.EventCount,
			&ws.TotalMicrounits,
			&ws.SealSHA256,
			&ws.SealedBy,
			&ws.ClosedAt,
		)
		if errors.Is(scanErr, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if scanErr != nil {
			return fmt.Errorf("failed getting window seal: %w", scanErr)
		}
		seal = ws
		return nil
	})
	if err != nil {
		return nil, err
	}
	return seal, nil
}

func (r *Repo) ListUsageEventsByRange(ctx context.Context, tenantID uuid.UUID, startTime, endTime time.Time, afterEventID string, limit int) ([]*domain.UsageEvent, error) {
	if limit <= 0 {
		limit = defaultReplayListLimit
	}
	var events []*domain.UsageEvent
	err := r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		rows, qErr := queryTraced(ctx, tx, listUsageEventsByRangeSQL, tenantID, startTime.UTC(), endTime.UTC(), afterEventID, limit)
		if qErr != nil {
			return fmt.Errorf("failed querying usage events by range: %w", qErr)
		}
		collected, collectErr := pgx.CollectRows(rows, func(row pgx.CollectableRow) (*domain.UsageEvent, error) {
			ev := new(domain.UsageEvent)
			var statusStr string
			scanErr := row.Scan(
				&ev.TenantID,
				&ev.EventID,
				&ev.AccountID,
				&ev.MeterID,
				&ev.Amount,
				&ev.IdempotencyKey,
				&ev.EventTime,
				&ev.ArrivalTime,
				&ev.TargetWindowID,
				&ev.TraceContext,
				&statusStr,
				&ev.Metadata,
			)
			if statusStr != "" {
				ev.Status = domain.UsageEventStatus(statusStr)
			} else {
				ev.Status = domain.UsageEventStatusAccepted
			}
			return ev, scanErr
		})
		if collectErr != nil {
			return fmt.Errorf("failed scanning usage event row: %w", collectErr)
		}
		events = collected
		return nil
	})
	if err != nil {
		return nil, err
	}
	return events, nil
}

func execSnapshotBatch(ctx context.Context, tx pgx.Tx, snapshots []*domain.WindowSnapshot) (retErr error) {
	batch := new(pgx.Batch)
	annotatedSQL := AnnotateSQL(ctx, insertWindowSnapshotSQL)
	for _, snap := range snapshots {
		batch.Queue(annotatedSQL,
			snap.SnapshotID, snap.TenantID, snap.WindowID, snap.AccountID, snap.MeterID,
			snap.TotalAmount, snap.EventCount, snap.PayloadChecksum, snap.ClosedAt, snap.ClosedBy, snap.CreatedAt,
		)
	}
	br := tx.SendBatch(ctx, batch)
	defer func() {
		if closeErr := br.Close(); closeErr != nil && retErr == nil {
			retErr = fmt.Errorf("failed closing window snapshot batch: %w", closeErr)
		}
	}()
	for _, snap := range snapshots {
		if _, bErr := br.Exec(); bErr != nil {
			return fmt.Errorf("failed inserting window snapshot for account %s: %w", snap.AccountID, bErr)
		}
	}
	return nil
}

type windowCloseAggregation struct {
	snapshots       []*domain.WindowSnapshot
	allDigestItems  []domain.EventDigestItem
	totalMicrounits int64
	totalEventCount int64
}

func collectWindowCloseEvents(
	ctx context.Context,
	tx pgx.Tx,
	tenantID uuid.UUID,
	windowID, meterID string,
	now time.Time,
) (*windowCloseAggregation, error) {
	rows, qErr := queryTraced(ctx, tx, closeWindowSelectEventsSQL, tenantID, windowID)
	if qErr != nil {
		return nil, fmt.Errorf("failed querying usage events: %w", qErr)
	}

	type accountEvents struct {
		digestItems             []domain.EventDigestItem
		totalAmount, eventCount int64
	}

	eventsByAccount := make(map[string]*accountEvents)
	agg := new(windowCloseAggregation)

	var eventID, accountID string
	var amount int64
	var eventTime time.Time
	scans := [...]any{&eventID, &accountID, &amount, &eventTime}
	if _, iterErr := pgx.ForEachRow(rows, scans[:], func() error {
		ae, exists := eventsByAccount[accountID]
		if !exists {
			ae = new(accountEvents)
			eventsByAccount[accountID] = ae
		}
		item := domain.EventDigestItem{
			EventID:   eventID,
			Amount:    amount,
			EventTime: eventTime,
		}
		ae.digestItems = append(ae.digestItems, item)
		agg.allDigestItems = append(agg.allDigestItems, item)
		nextTotal, addErr := domain.SafeAdd(ae.totalAmount, amount)
		if addErr != nil {
			return fmt.Errorf("window snapshot amount overflow for account %s: %w", accountID, addErr)
		}
		nextWindowTotal, wAddErr := domain.SafeAdd(agg.totalMicrounits, amount)
		if wAddErr != nil {
			return fmt.Errorf("window seal amount overflow for window %s: %w", windowID, wAddErr)
		}
		ae.totalAmount = nextTotal
		ae.eventCount++
		agg.totalMicrounits = nextWindowTotal
		agg.totalEventCount++
		return nil
	}); iterErr != nil {
		return nil, fmt.Errorf("failed reading window usage events: %w", iterErr)
	}

	if len(eventsByAccount) == 0 {
		agg.snapshots = []*domain.WindowSnapshot{}
		return agg, nil
	}

	agg.snapshots = make([]*domain.WindowSnapshot, 0, len(eventsByAccount))
	for _, accID := range slices.Sorted(maps.Keys(eventsByAccount)) {
		ae := eventsByAccount[accID]
		agg.snapshots = append(agg.snapshots, new(domain.WindowSnapshot{
			SnapshotID:      uuid.NewV7(),
			TenantID:        tenantID,
			WindowID:        windowID,
			AccountID:       accID,
			MeterID:         meterID,
			TotalAmount:     ae.totalAmount,
			EventCount:      ae.eventCount,
			PayloadChecksum: domain.ComputeSnapshotChecksum(ae.digestItems),
			ClosedAt:        now,
			ClosedBy:        closerDaemonActor,
			CreatedAt:       now,
		}))
	}
	return agg, nil
}

func persistWindowCloseArtifacts(
	ctx context.Context,
	tx pgx.Tx,
	tenantID uuid.UUID,
	windowID, meterID string,
	now time.Time,
	agg *windowCloseAggregation,
) error {
	if len(agg.snapshots) == 1 {
		snap := agg.snapshots[0]
		if _, execErr := execTraced(ctx, tx, insertWindowSnapshotSQL,
			snap.SnapshotID, snap.TenantID, snap.WindowID, snap.AccountID, snap.MeterID,
			snap.TotalAmount, snap.EventCount, snap.PayloadChecksum, snap.ClosedAt, snap.ClosedBy, snap.CreatedAt,
		); execErr != nil {
			return fmt.Errorf("failed inserting window snapshot for account %s: %w", snap.AccountID, execErr)
		}
	} else if len(agg.snapshots) > 1 {
		if batchErr := execSnapshotBatch(ctx, tx, agg.snapshots); batchErr != nil {
			return batchErr
		}
	}

	sealSHA256 := domain.ComputeSnapshotChecksum(agg.allDigestItems)
	if _, sealErr := execTraced(ctx, tx, insertWindowSealSQL,
		tenantID, windowID, meterID, agg.totalEventCount, agg.totalMicrounits, sealSHA256, closerDaemonActor, now,
	); sealErr != nil {
		return fmt.Errorf("failed inserting window seal: %w", sealErr)
	}

	if _, execErr := execTraced(ctx, tx, closeWindowMarkClosedSQL, tenantID, windowID, now, agg.totalMicrounits); execErr != nil {
		return fmt.Errorf("failed updating window status: %w", execErr)
	}
	return nil
}

func (r *Repo) CloseWindowSerializable(ctx context.Context, tenantID uuid.UUID, windowID string) ([]*domain.WindowSnapshot, error) {
	if err := r.ensurePool(); err != nil {
		return nil, err
	}

	var snapshots []*domain.WindowSnapshot
	err := r.WithTenantSerializableTx(ctx, tenantID, func(tx pgx.Tx) error {
		var w domain.BillingWindow
		var status string
		lockErr := queryRowTraced(ctx, tx, closeWindowLockSQL, tenantID, windowID).Scan(
			&w.TenantID, &w.WindowID, &w.MeterID, &w.StartTime, &w.EndTime,
			&w.WatermarkTime, &w.GracePeriodSeconds, &status,
		)
		if errors.Is(lockErr, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if lockErr != nil {
			return fmt.Errorf("failed locking billing window: %w", lockErr)
		}
		w.Status = domain.WindowState(status)
		if w.Status != domain.WindowStateOpen && w.Status != domain.WindowStatePendingClose {
			return ErrAlreadyClosed
		}

		now := time.Now().UTC()
		agg, colErr := collectWindowCloseEvents(ctx, tx, tenantID, windowID, w.MeterID, now)
		if colErr != nil {
			return colErr
		}
		if persistErr := persistWindowCloseArtifacts(ctx, tx, tenantID, windowID, w.MeterID, now, agg); persistErr != nil {
			return persistErr
		}
		snapshots = agg.snapshots
		return nil
	})
	if err != nil {
		return nil, err
	}
	return snapshots, nil
}

func (r *Repo) GetActiveTenants(ctx context.Context) ([]uuid.UUID, error) {
	if err := r.ensurePool(); err != nil {
		return nil, err
	}

	rows, err := queryTraced(ctx, r.pool, getActiveTenantsSQL)
	if err != nil {
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr != nil && pgErr.SQLState() == SQLStateUndefinedFunction {
			rows, err = queryTraced(ctx, r.pool, getActiveTenantsFallbackSQL)
			if err != nil {
				return nil, fmt.Errorf("query active tenants fallback: %w", err)
			}
		} else {
			return nil, fmt.Errorf("query active tenants: %w", err)
		}
	}

	tenants, collectErr := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if collectErr != nil {
		return nil, fmt.Errorf("scan active tenant: %w", collectErr)
	}
	return tenants, nil
}

func (r *Repo) queryWindowsForTenant(ctx context.Context, tenantID uuid.UUID, querySQL, queryLabel string, asOf time.Time) ([]*domain.BillingWindow, error) {
	var windows []*domain.BillingWindow
	err := r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		rows, qErr := queryTraced(ctx, tx, querySQL, asOf)
		if qErr != nil {
			return fmt.Errorf("failed to query %s for tenant: %w", queryLabel, qErr)
		}
		var collectErr error
		windows, collectErr = collectBillingWindows(rows)
		if collectErr != nil {
			return fmt.Errorf("failed scanning billing window: %w", collectErr)
		}
		return nil
	})
	return windows, err
}

func (r *Repo) queryWindowsAcrossTenants(ctx context.Context, querySQL, queryLabel string, asOf time.Time) ([]*domain.BillingWindow, error) {
	if err := r.ensurePool(); err != nil {
		return nil, err
	}
	if tenantID, ok := TenantIDFromContext(ctx); ok {
		return r.queryWindowsForTenant(ctx, tenantID, querySQL, queryLabel, asOf)
	}

	tenants, err := r.GetActiveTenants(ctx)
	if err != nil {
		return nil, err
	}
	if len(tenants) == 0 {
		return nil, nil
	}

	var allWindows []*domain.BillingWindow
	for _, t := range tenants {
		windows, wErr := r.queryWindowsForTenant(ctx, t, querySQL, queryLabel, asOf)
		if wErr != nil {
			return nil, wErr
		}
		allWindows = append(allWindows, windows...)
	}
	return allWindows, nil
}

func (r *Repo) GetExpiredOpenWindows(ctx context.Context, asOf time.Time) ([]*domain.BillingWindow, error) {
	return r.queryWindowsAcrossTenants(ctx, getExpiredOpenWindowsSQL, "expired open windows", asOf)
}

func (r *Repo) TransitionToClosing(ctx context.Context, tenantID uuid.UUID, windowID string) error {
	return r.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		if _, err := execTraced(ctx, tx, transitionWindowToClosingSQL, tenantID, windowID); err != nil {
			return fmt.Errorf("failed to transition window to pending_close: %w", err)
		}
		return nil
	})
}

func (r *Repo) GetClosingWindows(ctx context.Context, asOf time.Time) ([]*domain.BillingWindow, error) {
	return r.queryWindowsAcrossTenants(ctx, getClosingWindowsSQL, "closing windows", asOf)
}

func (r *Repo) RecordLateAdjustment(ctx context.Context, tx pgx.Tx, adj *domain.LateAdjustment) error {
	if adj == nil {
		return errors.New(errMsgNilLateAdjustment)
	}
	return r.withOptionalTenantTx(ctx, adj.TenantID, tx, func(scopedTx pgx.Tx) error {
		return r.insertLateAdjustmentWithTx(ctx, scopedTx, adj)
	})
}

func (r *Repo) insertLateAdjustmentWithTx(ctx context.Context, tx pgx.Tx, adj *domain.LateAdjustment) error {
	_, err := execTraced(ctx, tx, insertLateAdjustmentSQL,
		adj.AdjustmentID,
		adj.TenantID,
		adj.SourceEventID,
		adj.ClosedWindowID,
		adj.EffectiveWindowID,
		adj.AccountID,
		adj.MeterID,
		adj.Amount,
		string(adj.Reason),
		adj.Metadata,
		adj.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("failed to insert late adjustment: %w", err)
	}
	return nil
}

func (r *Repo) UpdateConsumerInbox(ctx context.Context, tx pgx.Tx, inbox *domain.KafkaConsumerInbox) error {
	if inbox == nil {
		return errors.New(errMsgNilConsumerInbox)
	}
	var target querier
	if tx != nil {
		target = tx
	} else {
		if poolErr := r.ensurePool(); poolErr != nil {
			return poolErr
		}
		target = r.pool
	}
	if _, err := execTraced(ctx, target, upsertConsumerInboxSQL,
		inbox.ConsumerGroup,
		inbox.Topic,
		inbox.Partition,
		inbox.LastProcessedOffset,
		inbox.FencingToken,
	); err != nil {
		return fmt.Errorf("failed to update consumer inbox: %w", err)
	}
	return nil
}
