package testutil

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

const (
	DefaultMeterID      = "meter-synth-default"
	DefaultUsageTopic   = "usage_events"
	DefaultRehydrateTTL = 86400
	TraceParentHeader   = "traceparent"
	RedisBalanceField   = "balance"

	StatusOK              = 200
	StatusTooManyRequests = 429

	defaultQuotaLimit          = int64(1_000_000_000)
	defaultOpTimeout           = 30 * time.Second
	defaultPoolMaxConns        = int32(35)
	defaultPoolMinConns        = int32(5)
	defaultRedisPoolSize       = 8
	defaultRedisMinIdleConns   = 4
	defaultRedisDialTimeout    = 5 * time.Second
	defaultRedisIOTimeout      = 5 * time.Second
	defaultRedisPoolTimeout    = 10 * time.Second
	defaultKafkaDialTimeout    = 2 * time.Second
	defaultCBFailureThreshold  = 3
	defaultCBSuccessThreshold  = 2
	defaultCBResetTimeout      = 100 * time.Millisecond
	defaultAdmissionTimeout    = 5 * time.Second
	seedAccountMaxAttempts     = 3
	seedAccountRetryStepMs     = 15
	defaultWindowHalfSpan      = time.Hour
	defaultWindowWatermarkSpan = 2 * time.Hour

	tenantUUIDSeedPrefix = "lateledger:tenant:"
)

var (
	rehydrateQuotaLuaScript = redis.NewScript(admission.RehydrateQuotaScript)
	errRedisUnavailable     = errors.New("redis: connection refused")
)

type Account struct {
	TenantID, AccountID       string
	QuotaLimit, ConsumedUnits MicroUnit
	AdmissionEpoch            int64
	AllowOverage              bool
}

type AdmitRequest struct {
	EventTime                                                           time.Time
	TenantID, AccountID, MeterID, WindowID, IdempotencyKey, TraceParent string
	Units                                                               MicroUnit
}

type AdmissionDecision struct {
	ErrorCode, Reason, EventID, TraceParent string
	RemainingUnits                          MicroUnit
	Epoch                                   int64
	StatusCode                              int
	Admitted, FallbackUsed                  bool
}

func ParseOrDeriveTenantUUID(tenantID string) uuid.UUID {
	u, err := uuid.Parse(tenantID)
	if err == nil {
		return u
	}

	return domain.DeriveDeterministicUUIDv4(tenantUUIDSeedPrefix + tenantID)
}

type PostgresStoreAdapter struct {
	repo *postgres.Repo
	pool *pgxpool.Pool
}

func (s *PostgresStoreAdapter) EnsureMeterAndBalance(ctx context.Context, tenantUUID uuid.UUID, accountID, meterID string) error {
	meterID = cmp.Or(meterID, DefaultMeterID)
	return s.repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, ensureMeterSQL, tenantUUID, meterID, meterID); err != nil {
			return err
		}

		var exists bool
		err := tx.QueryRow(ctx, quotaBalanceExistsSQL, tenantUUID, accountID, meterID).Scan(&exists)
		if err != nil {
			return err
		}
		if !exists {
			limit := defaultQuotaLimit
			if scanErr := tx.QueryRow(ctx, getAccountAllocatedLimitSQL, tenantUUID, accountID).Scan(&limit); scanErr != nil && !errors.Is(scanErr, pgx.ErrNoRows) {
				return scanErr
			}
			if limit <= 0 {
				limit = defaultQuotaLimit
			}

			if _, err = tx.Exec(ctx, ensureQuotaBalanceSQL, tenantUUID, accountID, meterID, limit); err != nil {
				return err
			}
		}

		return nil
	})
}

func (s *PostgresStoreAdapter) SeedAccount(
	ctx context.Context,
	tenantID, accountID, meterID string,
	limit MicroUnit,
	allowOverage bool,
) error {
	tenantUUID := ParseOrDeriveTenantUUID(tenantID)
	meterID = cmp.Or(meterID, DefaultMeterID)

	var err error
	for attempt := range seedAccountMaxAttempts {
		err = s.repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
			for _, stmt := range [...]struct {
				query string
				args  []any
			}{
				{query: upsertTenantSQL, args: []any{tenantUUID, tenantID}},
				{query: upsertMeterSQL, args: []any{tenantUUID, meterID, meterID, allowOverage}},
				{query: upsertAccountSQL, args: []any{tenantUUID, accountID, accountID}},
				{query: upsertQuotaBalanceSQL, args: []any{tenantUUID, accountID, meterID, int64(limit)}},
			} {
				if _, execErr := tx.Exec(ctx, stmt.query, stmt.args...); execErr != nil {
					return execErr
				}
			}
			return nil
		})
		if err == nil {
			return nil
		}

		timer := time.NewTimer(time.Duration(seedAccountRetryStepMs*(attempt+1)) * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("seed account canceled for tenant %s, account %s: %w", tenantID, accountID, ctx.Err())
		case <-timer.C:
		}
	}

	return fmt.Errorf("seed account failed for tenant %s, account %s after %d attempts: %w", tenantID, accountID, seedAccountMaxAttempts, err)
}

func (s *PostgresStoreAdapter) GetAccount(ctx context.Context, tenantID, accountID string) (*Account, bool, error) {
	tenantUUID := ParseOrDeriveTenantUUID(tenantID)

	var epoch, allocated, consumed int64
	var allowOverage bool
	var found bool

	err := s.repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		scanErr := tx.QueryRow(ctx, getAccountSummarySQL, tenantUUID, accountID).Scan(&epoch, &allocated, &consumed, &allowOverage)
		if errors.Is(scanErr, pgx.ErrNoRows) {
			return nil
		}
		if scanErr != nil {
			return scanErr
		}
		found = true
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	if !found {
		return nil, false, nil
	}

	return new(Account{
		TenantID:       tenantID,
		AccountID:      accountID,
		QuotaLimit:     MicroUnit(allocated),
		ConsumedUnits:  MicroUnit(consumed),
		AdmissionEpoch: epoch,
		AllowOverage:   allowOverage,
	}), true, nil
}

func (s *PostgresStoreAdapter) PessimisticAdmit(ctx context.Context, req AdmitRequest) (*AdmissionDecision, error) {
	tenantUUID := ParseOrDeriveTenantUUID(req.TenantID)
	meterID := cmp.Or(req.MeterID, DefaultMeterID)

	if err := s.EnsureMeterAndBalance(ctx, tenantUUID, req.AccountID, meterID); err != nil {
		return nil, err
	}

	admitCtx := postgres.WithIdempotencyKey(ctx, req.IdempotencyKey)
	res, err := s.repo.PessimisticAdmit(admitCtx, tenantUUID, req.AccountID, meterID, int64(req.Units))
	if err != nil {
		return nil, err
	}

	statusCode := StatusOK
	errCode := ""
	if !res.Admitted {
		statusCode = StatusTooManyRequests
		errCode = ErrCodeInv02OverAdmit
	}

	eventID := cmp.Or(res.EventID, NextSyntheticID("evt-fallback"))

	return new(AdmissionDecision{
		Admitted:       res.Admitted,
		RemainingUnits: MicroUnit(res.Remaining),
		Epoch:          res.CurrentEpoch,
		FallbackUsed:   true,
		StatusCode:     statusCode,
		ErrorCode:      errCode,
		Reason:         res.Reason,
		EventID:        eventID,
		TraceParent:    req.TraceParent,
	}), nil
}

func (s *PostgresStoreAdapter) RollbackPessimisticAdmit(ctx context.Context, tenantID, accountID string, units MicroUnit, idempotencyKey string) error {
	tenantUUID := ParseOrDeriveTenantUUID(tenantID)
	return s.repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, rollbackQuotaBalanceSQL, tenantUUID, accountID, int64(units)); err != nil {
			return err
		}
		if idempotencyKey != "" {
			if _, err := tx.Exec(ctx, rollbackReservationsSQL, tenantUUID, accountID); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *PostgresStoreAdapter) InsertEventTx(ctx context.Context, ev UsageEvent) (bool, error) {
	tenantUUID := ParseOrDeriveTenantUUID(ev.TenantID)
	meterID := cmp.Or(ev.MeterID, DefaultMeterID)
	eventTime := ev.EventTime
	if eventTime.IsZero() {
		eventTime = SynthEpoch
	}
	ev.EventID = cmp.Or(ev.EventID, NextSyntheticID("evt-synth"))

	var targetWin any
	if ev.WindowID != "" {
		targetWin = ev.WindowID
	}

	var inserted bool
	err := s.repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, ensureMeterSQL, tenantUUID, meterID, meterID); err != nil {
			return err
		}

		if ev.WindowID != "" {
			if _, err := tx.Exec(
				ctx,
				ensureBillingWindowSQL,
				tenantUUID,
				ev.WindowID,
				meterID,
				eventTime.Add(-defaultWindowHalfSpan),
				eventTime.Add(defaultWindowHalfSpan),
				eventTime.Add(defaultWindowWatermarkSpan),
			); err != nil {
				return err
			}
		}

		tag, err := tx.Exec(ctx, insertUsageEventSQL, tenantUUID, ev.EventID, ev.AccountID, meterID, int64(ev.Units), ev.IdempotencyKey, eventTime, ev.TraceParent, targetWin)
		if err != nil {
			return err
		}

		if tag.RowsAffected() > 0 {
			inserted = true
			if _, incErr := tx.Exec(ctx, incrementQuotaConsumedSQL, tenantUUID, ev.AccountID, int64(ev.Units), meterID); incErr != nil {
				return incErr
			}
		}

		return nil
	})

	return inserted, err
}

func (s *PostgresStoreAdapter) CommitInboxOffset(ctx context.Context, topic string, partition int32, offset int64) error {
	_, err := s.pool.Exec(ctx, upsertInboxOffsetSQL, topic, partition, offset)
	return err
}

func (s *PostgresStoreAdapter) GetInboxOffset(ctx context.Context, topic string, partition int32) (int64, error) {
	var offset int64
	err := s.pool.QueryRow(ctx, getInboxOffsetSQL, topic, partition).Scan(&offset)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return offset, err
}

func (s *PostgresStoreAdapter) HasEvent(ctx context.Context, tenantID, accountID, idempotencyKey string) (bool, error) {
	tenantUUID := ParseOrDeriveTenantUUID(tenantID)
	var found bool
	err := s.repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		var dummy int
		scanErr := tx.QueryRow(ctx, hasUsageEventByAccountKeySQL, tenantUUID, accountID, idempotencyKey).Scan(&dummy)
		if errors.Is(scanErr, pgx.ErrNoRows) {
			return nil
		}
		if scanErr != nil {
			return scanErr
		}
		found = true
		return nil
	})
	return found, err
}

func (s *PostgresStoreAdapter) GetEventsForAccount(ctx context.Context, tenantID, accountID string) ([]UsageEvent, error) {
	tenantUUID := ParseOrDeriveTenantUUID(tenantID)
	var events []UsageEvent
	err := s.repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		rows, qErr := tx.Query(ctx, listUsageEventsForAccountSQL, tenantUUID, accountID)
		if qErr != nil {
			return qErr
		}
		var collectErr error
		events, collectErr = scanUsageEvents(rows)
		return collectErr
	})
	return events, err
}

func scanUsageEvents(rows pgx.Rows) ([]UsageEvent, error) {
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (UsageEvent, error) {
		var ev UsageEvent
		var amount int64
		err := row.Scan(
			&ev.EventID,
			&ev.TenantID,
			&ev.AccountID,
			&ev.MeterID,
			&ev.WindowID,
			&amount,
			&ev.IdempotencyKey,
			&ev.EventTime,
			&ev.TraceParent,
			&ev.CreatedAt,
		)
		ev.Units = MicroUnit(amount)
		return ev, err
	})
}

func (s *PostgresStoreAdapter) GetTotalConsumedUnits(ctx context.Context, tenantID, accountID string) (MicroUnit, error) {
	tenantUUID := ParseOrDeriveTenantUUID(tenantID)
	var total int64
	err := s.repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, sumUsageEventsSQL, tenantUUID, accountID).Scan(&total)
	})
	if err != nil {
		return 0, err
	}

	return MicroUnit(total), nil
}

type RedisClientAdapter struct {
	client    *redis.Client
	store     *PostgresStoreAdapter
	available atomic.Bool
}

func (r *RedisClientAdapter) SetAvailable(available bool) {
	r.available.Store(available)
}

func (r *RedisClientAdapter) IsAvailable() bool {
	return r.available.Load()
}

func (r *RedisClientAdapter) FlushAll(ctx context.Context) error {
	if !r.IsAvailable() {
		return errRedisUnavailable
	}

	return r.client.FlushAll(ctx).Err()
}

func (r *RedisClientAdapter) RehydrateMeterLua(
	ctx context.Context,
	tenantID, accountID, meterID string,
	pgEpoch int64,
	remaining MicroUnit,
	ttlSeconds int,
) error {
	if !r.IsAvailable() {
		return errRedisUnavailable
	}
	meterID = cmp.Or(meterID, DefaultMeterID)
	if ttlSeconds <= 0 {
		ttlSeconds = DefaultRehydrateTTL
	}

	tenantUUID := ParseOrDeriveTenantUUID(tenantID)
	key := admission.QuotaKey(tenantUUID, accountID, meterID)
	_, err := rehydrateQuotaLuaScript.Run(ctx, r.client, []string{key}, int64(remaining), int64(0), int64(0), pgEpoch, ttlSeconds).Result()
	return err
}

func (r *RedisClientAdapter) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	if !r.IsAvailable() {
		cmd := redis.NewCmd(ctx)
		cmd.SetErr(errRedisUnavailable)
		return cmd
	}
	return r.client.Eval(ctx, script, keys, args...)
}

func (r *RedisClientAdapter) EvalSha(ctx context.Context, sha1 string, keys []string, args ...any) *redis.Cmd {
	if !r.IsAvailable() {
		cmd := redis.NewCmd(ctx)
		cmd.SetErr(errRedisUnavailable)
		return cmd
	}
	return r.client.EvalSha(ctx, sha1, keys, args...)
}

func (r *RedisClientAdapter) EvalRO(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	if !r.IsAvailable() {
		cmd := redis.NewCmd(ctx)
		cmd.SetErr(errRedisUnavailable)
		return cmd
	}
	return r.client.EvalRO(ctx, script, keys, args...)
}

func (r *RedisClientAdapter) EvalShaRO(ctx context.Context, sha1 string, keys []string, args ...any) *redis.Cmd {
	if !r.IsAvailable() {
		cmd := redis.NewCmd(ctx)
		cmd.SetErr(errRedisUnavailable)
		return cmd
	}
	return r.client.EvalShaRO(ctx, sha1, keys, args...)
}

func (r *RedisClientAdapter) ScriptExists(ctx context.Context, hashes ...string) *redis.BoolSliceCmd {
	if !r.IsAvailable() {
		cmd := redis.NewBoolSliceCmd(ctx)
		cmd.SetErr(errRedisUnavailable)
		return cmd
	}
	return r.client.ScriptExists(ctx, hashes...)
}

func (r *RedisClientAdapter) ScriptLoad(ctx context.Context, script string) *redis.StringCmd {
	if !r.IsAvailable() {
		cmd := redis.NewStringCmd(ctx)
		cmd.SetErr(errRedisUnavailable)
		return cmd
	}
	return r.client.ScriptLoad(ctx, script)
}

func (r *RedisClientAdapter) Del(ctx context.Context, keys ...string) *redis.IntCmd {
	if !r.IsAvailable() {
		cmd := redis.NewIntCmd(ctx)
		cmd.SetErr(errRedisUnavailable)
		return cmd
	}
	return r.client.Del(ctx, keys...)
}

type TestHarness struct {
	KafkaProducer  kafka.EventProducer
	Repo           *postgres.Repo
	DBPool         *pgxpool.Pool
	RedisClient    *redis.Client
	CircuitBreaker *admission.CircuitBreaker
	Admission      *admission.RedisEngine
	Store          *PostgresStoreAdapter
	Redis          *RedisClientAdapter
}

type sharedFixtures struct {
	repo        *postgres.Repo
	dbPool      *pgxpool.Pool
	redisClient *redis.Client
	kafkaClient *kgo.Client
	producer    *kafka.FranzProducer
}

var (
	sharedMu             sync.Mutex
	sharedDBPool         *pgxpool.Pool
	sharedRepo           *postgres.Repo
	sharedRedisClient    *redis.Client
	sharedKafkaClient    *kgo.Client
	sharedProducer       *kafka.FranzProducer
	sharedTracerShutdown func(context.Context) error
	sharedLockRelease    func()
	sharedInitOnce       sync.Once
	errSharedInit        error
)

func initSharedFixtures() (*sharedFixtures, error) {
	sharedMu.Lock()
	defer sharedMu.Unlock()

	sharedInitOnce.Do(func() {
		if !processLockHeld.Load() {
			rel, lockErr := acquireFileLock(integrationLockFileName)
			if lockErr != nil {
				errSharedInit = lockErr
				return
			}
			sharedLockRelease = rel
		}

		ctx, cancel := context.WithTimeout(context.Background(), defaultOpTimeout)
		defer cancel()

		_, tpShutdown, tpErr := telemetry.InitTracer(ctx, telemetry.TracerConfig{
			ServiceName: "lateledger-integration-tests",
		})
		if tpErr != nil {
			errSharedInit = tpErr
			return
		}
		sharedTracerShutdown = tpShutdown

		pgURL := ResolvePostgresURL()
		redisAddr := ResolveRedisAddr()
		kafkaBrokers := ResolveKafkaBrokers()

		poolConfig, err := pgxpool.ParseConfig(pgURL)
		if err != nil {
			errSharedInit = err
			return
		}
		poolConfig.MaxConns = defaultPoolMaxConns
		poolConfig.MinConns = defaultPoolMinConns

		pgPool, err := pgxpool.NewWithConfig(ctx, poolConfig)
		if err != nil {
			errSharedInit = err
			return
		}
		if migErr := postgres.MigrateAll(ctx, pgPool); migErr != nil {
			pgPool.Close()
			errSharedInit = migErr
			return
		}
		repo := postgres.NewRepository(pgPool)

		rdb := redis.NewClient(new(redis.Options{
			Addr:                  redisAddr,
			PoolSize:              defaultRedisPoolSize,
			MinIdleConns:          defaultRedisMinIdleConns,
			DialTimeout:           defaultRedisDialTimeout,
			ReadTimeout:           defaultRedisIOTimeout,
			WriteTimeout:          defaultRedisIOTimeout,
			PoolTimeout:           defaultRedisPoolTimeout,
			ContextTimeoutEnabled: true,
		}))

		kClient, err := kgo.NewClient(
			kgo.SeedBrokers(kafkaBrokers),
			kgo.AllowAutoTopicCreation(),
			kgo.ProducerBatchCompression(kgo.GzipCompression(), kgo.NoCompression()),
			kgo.Dialer(func(dialCtx context.Context, _, _ string) (net.Conn, error) {
				return new(net.Dialer{Timeout: defaultKafkaDialTimeout}).DialContext(dialCtx, networkTCP, kafkaBrokers)
			}),
		)
		if err != nil {
			_ = rdb.Close()
			pgPool.Close()
			errSharedInit = err
			return
		}

		producer := kafka.NewFranzProducerWithClient(kClient, DefaultUsageTopic, nil)

		sharedDBPool = pgPool
		sharedRepo = repo
		sharedRedisClient = rdb
		sharedKafkaClient = kClient
		sharedProducer = producer
	})

	if errSharedInit != nil {
		return nil, errSharedInit
	}

	return new(sharedFixtures{
		dbPool:      sharedDBPool,
		repo:        sharedRepo,
		redisClient: sharedRedisClient,
		kafkaClient: sharedKafkaClient,
		producer:    sharedProducer,
	}), nil
}

func NewTestHarness(tb testing.TB) *TestHarness {
	tb.Helper()

	fx, err := initSharedFixtures()
	if err != nil {
		tb.Fatalf("initialize test harness fixtures: %v", err)
	}

	ctx, cancel := context.WithTimeout(tb.Context(), defaultOpTimeout)
	defer cancel()

	store := new(PostgresStoreAdapter{pool: fx.dbPool, repo: fx.repo})
	redisAdapter := new(RedisClientAdapter{client: fx.redisClient, store: store})
	redisAdapter.available.Store(true)

	cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
		FailureThreshold: defaultCBFailureThreshold,
		SuccessThreshold: defaultCBSuccessThreshold,
		ResetTimeout:     defaultCBResetTimeout,
	})
	admEngine := admission.NewEngine(fx.redisClient, fx.repo, cb, admission.EngineConfig{
		Timeout: defaultAdmissionTimeout,
	})

	h := new(TestHarness{
		DBPool:         fx.dbPool,
		Repo:           fx.repo,
		RedisClient:    fx.redisClient,
		CircuitBreaker: cb,
		Admission:      admEngine,
		KafkaProducer:  fx.producer,
		Store:          store,
		Redis:          redisAdapter,
	})

	if truncErr := h.TruncateTables(ctx); truncErr != nil {
		tb.Fatalf("truncate tables during harness setup: %v", truncErr)
	}
	if flushErr := redisAdapter.FlushAll(ctx); flushErr != nil {
		tb.Fatalf("flush redis during harness setup: %v", flushErr)
	}

	tb.Cleanup(func() {
		redisAdapter.SetAvailable(true)
	})

	return h
}

func CloseSharedFixtures() {
	sharedMu.Lock()
	kClient := sharedKafkaClient
	rClient := sharedRedisClient
	dbPool := sharedDBPool
	tpShutdown := sharedTracerShutdown
	lockRel := sharedLockRelease

	sharedKafkaClient = nil
	sharedRedisClient = nil
	sharedDBPool = nil
	sharedRepo = nil
	sharedProducer = nil
	sharedTracerShutdown = nil
	sharedLockRelease = nil
	sharedInitOnce = sync.Once{}
	errSharedInit = nil
	sharedMu.Unlock()

	if tpShutdown != nil {
		_ = tpShutdown(context.Background())
	}
	if kClient != nil {
		kClient.Close()
	}
	if rClient != nil {
		_ = rClient.Close()
	}
	if dbPool != nil {
		dbPool.Close()
	}
	closeDockerTunnels()
	if lockRel != nil {
		lockRel()
	}
}

func (h *TestHarness) TruncateTables(ctx context.Context) error {
	_, err := h.DBPool.Exec(ctx, truncateTablesSQL)
	return err
}

func NewLiveKafkaClient(extraOpts ...kgo.Opt) (*kgo.Client, error) {
	return newLiveKafkaClientCtx(context.Background(), extraOpts...)
}

func newLiveKafkaClientCtx(ctx context.Context, extraOpts ...kgo.Opt) (*kgo.Client, error) {
	kafkaBrokers := resolveKafkaBrokersCtx(ctx)
	opts := slices.Concat([]kgo.Opt{
		kgo.SeedBrokers(kafkaBrokers),
		kgo.AllowAutoTopicCreation(),
		kgo.ProducerBatchCompression(kgo.NoCompression()),
		kgo.Dialer(func(dialCtx context.Context, _, _ string) (net.Conn, error) {
			return new(net.Dialer{Timeout: defaultKafkaDialTimeout}).DialContext(dialCtx, networkTCP, kafkaBrokers)
		}),
	}, extraOpts)

	return kgo.NewClient(opts...)
}
