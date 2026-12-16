package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"

	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/internal/closer"
	"github.com/flexer2006/lateledger/internal/config"
	"github.com/flexer2006/lateledger/internal/domain"
	grpcservice "github.com/flexer2006/lateledger/internal/grpc"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

type quotaAdmitterAdapter struct {
	engine *admission.RedisEngine
}

func newQuotaAdmitterAdapter(engine *admission.RedisEngine) grpcservice.QuotaAdmitter {
	return quotaAdmitterAdapter{engine: engine}
}

func (a quotaAdmitterAdapter) AdmitEvent(ctx context.Context, tenantID uuid.UUID, accountID, meterID string, deltaMicro int64) (*domain.AdmissionResult, error) {
	return a.engine.AdmitEvent(ctx, tenantID, accountID, meterID, deltaMicro)
}

func (a quotaAdmitterAdapter) RefundQuota(ctx context.Context, tenantID uuid.UUID, accountID, meterID string, deltaMicro int64, degraded bool) error {
	return a.engine.RefundQuota(ctx, tenantID, accountID, meterID, deltaMicro, degraded)
}

type usageEventProducerAdapter struct {
	producer *kafka.FranzProducer
}

func newUsageEventProducerAdapter(producer *kafka.FranzProducer) grpcservice.UsageEventProducer {
	return usageEventProducerAdapter{producer: producer}
}

func (p usageEventProducerAdapter) ProduceUsageEvent(ctx context.Context, event *domain.UsageEvent) error {
	return p.producer.ProduceUsageEvent(ctx, event)
}

func (p usageEventProducerAdapter) Flush(ctx context.Context) error {
	return p.producer.Flush(ctx)
}

type lagCheckerAdapter struct {
	checker *kafka.AdminLagChecker
}

func newLagCheckerAdapter(checker *kafka.AdminLagChecker) closer.LagChecker {
	return lagCheckerAdapter{checker: checker}
}

func (a lagCheckerAdapter) GetConsumerLag(ctx context.Context) (int64, error) {
	return a.checker.GetConsumerLag(ctx)
}

const (
	balanceSourceRedisHotCache         = 1
	balanceSourcePostgresAuthoritative = 2
	redisBalanceField                  = "balance"
	redisEpochField                    = "epoch"
)

type activeWindowReaderAdapter struct {
	repo *postgres.Repo
}

func newActiveWindowReaderAdapter(repo *postgres.Repo) grpcservice.ActiveWindowReader {
	return activeWindowReaderAdapter{repo: repo}
}

func (a activeWindowReaderAdapter) GetActiveWindow(ctx context.Context, tenantID uuid.UUID, meterID string, eventTime time.Time) (*domain.BillingWindow, error) {
	return a.repo.GetActiveWindow(ctx, tenantID, meterID, eventTime)
}

type idempotencyCoordinatorAdapter struct {
	engine *admission.RedisEngine
}

func newIdempotencyCoordinatorAdapter(engine *admission.RedisEngine) grpcservice.IdempotencyCoordinator {
	return idempotencyCoordinatorAdapter{engine: engine}
}

func toGRPCIdempotencyRecord(r admission.IdempotencyRecord) grpcservice.IdempotencyRecord {
	return grpcservice.IdempotencyRecord{
		State:        r.State,
		Fingerprint:  r.Fingerprint,
		Nonce:        r.Nonce,
		EventID:      r.EventID,
		Remaining:    r.Remaining,
		Epoch:        r.Epoch,
		Degraded:     r.Degraded,
		WALPersisted: r.WALPersisted,
	}
}

func toAdmissionIdempotencyRecord(r grpcservice.IdempotencyRecord) admission.IdempotencyRecord {
	return admission.IdempotencyRecord{
		State:        r.State,
		Fingerprint:  r.Fingerprint,
		Nonce:        r.Nonce,
		EventID:      r.EventID,
		Remaining:    r.Remaining,
		Epoch:        r.Epoch,
		Degraded:     r.Degraded,
		WALPersisted: r.WALPersisted,
	}
}

func mapIdempotencyStatus(s admission.IdempotencyClaimStatus) grpcservice.IdempotencyStatus {
	switch s {
	case admission.IdempotencyClaimed:
		return grpcservice.IdempotencyClaimed
	case admission.IdempotencyInProgress:
		return grpcservice.IdempotencyInProgress
	case admission.IdempotencyFinalized:
		return grpcservice.IdempotencyFinalized
	case admission.IdempotencyConflict:
		return grpcservice.IdempotencyConflict
	default:
		return 0
	}
}

func (a idempotencyCoordinatorAdapter) ClaimIdempotency(ctx context.Context, tenantID uuid.UUID, accountID, meterID, idempotencyKey, fingerprint string, ttl time.Duration) (*grpcservice.IdempotencyClaim, error) {
	claim, err := a.engine.ClaimIdempotency(ctx, tenantID, accountID, meterID, idempotencyKey, fingerprint, ttl)
	if err != nil {
		return nil, err
	}
	if claim == nil {
		return nil, nil
	}
	return new(grpcservice.IdempotencyClaim{
		Record:   toGRPCIdempotencyRecord(claim.Record),
		Status:   mapIdempotencyStatus(claim.Status),
		Degraded: claim.Degraded,
	}), nil
}

func (a idempotencyCoordinatorAdapter) FinalizeIdempotency(ctx context.Context, tenantID uuid.UUID, idempotencyKey, nonce string, rec grpcservice.IdempotencyRecord, ttl time.Duration) error {
	return a.engine.FinalizeIdempotency(ctx, tenantID, idempotencyKey, nonce, toAdmissionIdempotencyRecord(rec), ttl)
}

func (a idempotencyCoordinatorAdapter) ReleaseIdempotency(ctx context.Context, tenantID uuid.UUID, idempotencyKey, nonce string) error {
	return a.engine.ReleaseIdempotency(ctx, tenantID, idempotencyKey, nonce)
}

func (a idempotencyCoordinatorAdapter) LookupDurableReplay(ctx context.Context, tenantID uuid.UUID, accountID, meterID, idempotencyKey, fingerprint string) (*domain.AdmissionResult, error) {
	return a.engine.LookupDurableReplay(ctx, tenantID, accountID, meterID, idempotencyKey, fingerprint)
}

type windowCloserAdapter struct {
	repo   *postgres.Repo
	daemon *closer.Daemon
	cfg    closer.Config
}

func newWindowCloserAdapter(repo *postgres.Repo, daemon *closer.Daemon, cfg closer.Config) grpcservice.WindowCloser {
	return windowCloserAdapter{repo: repo, daemon: daemon, cfg: cfg}
}

func (a windowCloserAdapter) CloseWindow(ctx context.Context, tenantID uuid.UUID, windowID string) ([]*domain.WindowSnapshot, error) {
	if a.daemon != nil {
		return a.daemon.CloseWindow(ctx, tenantID, windowID)
	}
	return closer.CloseWindow(ctx, a.repo, a.cfg, tenantID, windowID)
}

func (a windowCloserAdapter) GetWindowSeal(ctx context.Context, tenantID uuid.UUID, windowID string) (*domain.WindowSeal, error) {
	return a.repo.GetWindowSeal(ctx, tenantID, windowID)
}

type quotaTopUpperAdapter struct {
	repo *postgres.Repo
}

func newQuotaTopUpperAdapter(repo *postgres.Repo) grpcservice.QuotaTopUpper {
	return quotaTopUpperAdapter{repo: repo}
}

func (a quotaTopUpperAdapter) TopUpQuota(ctx context.Context, tenantID uuid.UUID, accountID, meterID string, deltaMicro int64) (*domain.QuotaBalance, int64, error) {
	return a.repo.TopUpQuota(ctx, tenantID, accountID, meterID, deltaMicro)
}

type accountBalanceStore interface {
	GetAccountBalance(ctx context.Context, tenantID uuid.UUID, accountID, meterID string) (*domain.QuotaBalance, int64, error)
	GetActiveWindow(ctx context.Context, tenantID uuid.UUID, meterID string, eventTime time.Time) (*domain.BillingWindow, error)
}

type balanceReaderAdapter struct {
	repo accountBalanceStore
	rdb  *redis.Client
	cb   *admission.CircuitBreaker
}

func newBalanceReaderAdapter(repo accountBalanceStore, rdb *redis.Client, cb *admission.CircuitBreaker) grpcservice.BalanceReader {
	return balanceReaderAdapter{repo: repo, rdb: rdb, cb: cb}
}

func (a balanceReaderAdapter) readRedisHotBalance(ctx context.Context, tenantID uuid.UUID, accountID, meterID string) (*grpcservice.AccountBalanceView, bool) {
	if meterID == "" || a.rdb == nil || a.cb == nil || a.cb.PeekState() != admission.StateClosed {
		return nil, false
	}
	fields, err := a.rdb.HGetAll(ctx, admission.QuotaKey(tenantID, accountID, meterID)).Result()
	if err != nil || len(fields) == 0 {
		return nil, false
	}
	bal, balErr := strconv.ParseInt(fields[redisBalanceField], 10, 64)
	epoch, epochErr := strconv.ParseInt(fields[redisEpochField], 10, 64)
	if balErr != nil || epochErr != nil {
		return nil, false
	}
	view := new(grpcservice.AccountBalanceView{
		AccountID:       accountID,
		MeterID:         meterID,
		Source:          balanceSourceRedisHotCache,
		RemainingAmount: bal,
		AdmissionEpoch:  epoch,
	})
	if a.repo != nil {
		if bw, winErr := a.repo.GetActiveWindow(ctx, tenantID, meterID, time.Now().UTC()); winErr == nil && bw != nil {
			view.ActiveWindowID = bw.WindowID
		}
		if qb, _, pgErr := a.repo.GetAccountBalance(ctx, tenantID, accountID, meterID); pgErr == nil && qb != nil {
			view.AllocatedAmount = qb.AllocatedAmount
			if qb.AllocatedAmount >= bal {
				view.ConsumedAmount = qb.AllocatedAmount - bal
			} else {
				view.ConsumedAmount = qb.ConsumedAmount
			}
			view.Version = qb.Version
		}
	}
	return view, true
}

func (a balanceReaderAdapter) GetAccountBalance(ctx context.Context, tenantID uuid.UUID, accountID, meterID string) (*grpcservice.AccountBalanceView, error) {
	if view, ok := a.readRedisHotBalance(ctx, tenantID, accountID, meterID); ok {
		return view, nil
	}
	if a.repo == nil {
		return nil, errors.New("postgres repository is not configured")
	}
	qb, epoch, err := a.repo.GetAccountBalance(ctx, tenantID, accountID, meterID)
	if err != nil {
		return nil, err
	}
	if qb == nil {
		return nil, nil
	}
	resolvedMeter := cmp.Or(meterID, qb.MeterID)
	activeWindowID := ""
	if bw, winErr := a.repo.GetActiveWindow(ctx, tenantID, resolvedMeter, time.Now().UTC()); winErr == nil && bw != nil {
		activeWindowID = bw.WindowID
	}
	return new(grpcservice.AccountBalanceView{
		AccountID:       qb.AccountID,
		MeterID:         qb.MeterID,
		ActiveWindowID:  activeWindowID,
		Source:          balanceSourcePostgresAuthoritative,
		AllocatedAmount: qb.AllocatedAmount,
		ConsumedAmount:  qb.ConsumedAmount,
		RemainingAmount: qb.RemainingAmount,
		AdmissionEpoch:  epoch,
		Version:         qb.Version,
	}), nil
}

func buildGRPCAuthenticator(cfg *config.Config) grpcservice.Authenticator {
	var auths []grpcservice.Authenticator
	if cfg.Server.Auth.HMACSecret != "" {
		auths = append(auths, grpcservice.NewHMACTokenAuthenticator([]byte(cfg.Server.Auth.HMACSecret)))
	}
	if cfg.Server.TLS.RequireClientCert {
		auths = append(auths, grpcservice.NewMTLSAuthenticator())
	}
	if tenantStr, tok, ok := strings.Cut(cfg.Server.Auth.StaticToken, ":"); ok && tok != "" {
		if tenantID, err := uuid.Parse(strings.TrimSpace(tenantStr)); err == nil && tenantID != uuid.Nil() {
			auths = append(auths, grpcservice.NewStaticTokenAuthenticator(map[string]uuid.UUID{tok: tenantID}))
		}
	}
	switch len(auths) {
	case 0:
		return nil
	case 1:
		return auths[0]
	default:
		return grpcservice.NewMultiAuthenticator(auths...)
	}
}

func buildGRPCServerConfig(
	cfg *config.Config,
	listenAddr string,
	closerHandler *grpcservice.CloserHandler,
	quotaHandler *grpcservice.QuotaHandler,
	queryHandler *grpcservice.QueryHandler,
) grpcservice.ServerConfig {
	srvCfg := grpcservice.DefaultServerConfig()
	srvCfg.ListenAddr = listenAddr
	srvCfg.ReflectionEnabled = cfg.Server.ReflectionEnabled
	srvCfg.TLS = grpcservice.TLSConfig{
		CertFile:             cfg.Server.TLS.CertFile,
		KeyFile:              cfg.Server.TLS.KeyFile,
		ClientCAFile:         cfg.Server.TLS.ClientCAFile,
		RequireClientCert:    cfg.Server.TLS.RequireClientCert,
		InsecureDevPlaintext: cfg.Server.TLS.InsecureDevPlaintext,
	}
	srvCfg.Authenticator = buildGRPCAuthenticator(cfg)
	srvCfg.Closer = closerHandler
	srvCfg.Quota = quotaHandler
	srvCfg.Query = queryHandler
	return srvCfg
}

const (
	defaultComponentShutdownTimeout = 2 * time.Second
	defaultKafkaFlushTimeout        = 5 * time.Second
	recommendedMinNofile            = 65536
	loggerSyncErrFormat             = "lateledger: logger sync error: %v\n"
)

func tuneNofileLimit(logger *zap.Logger) {
	var rlim unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &rlim); err != nil {
		logger.Warn("failed to read RLIMIT_NOFILE", zap.Error(err))
		return
	}
	if rlim.Cur < rlim.Max {
		target := rlim.Max
		if err := unix.Setrlimit(unix.RLIMIT_NOFILE, new(unix.Rlimit{Cur: target, Max: rlim.Max})); err != nil {
			logger.Warn("failed to raise soft RLIMIT_NOFILE", zap.Uint64("cur", rlim.Cur), zap.Uint64("max", rlim.Max), zap.Error(err))
		} else {
			rlim.Cur = target
		}
	}
	logger.Info("file descriptor limit configured", zap.Uint64("rlim_cur", rlim.Cur), zap.Uint64("rlim_max", rlim.Max))
	if rlim.Cur < recommendedMinNofile {
		logger.Warn("RLIMIT_NOFILE soft limit below recommended threshold", zap.Uint64("rlim_cur", rlim.Cur), zap.Uint64("recommended", recommendedMinNofile))
	}
}

func Run(ctx context.Context, cfg *config.Config) error {
	if cfg == nil {
		return errors.New("config must not be nil")
	}
	if err := cfg.ValidateAll(); err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}
	if cfg.Mode == config.ModeMigrate || cfg.Mode == config.ModeReplay {
		return fmt.Errorf("mode %q is not a server runtime mode", cfg.Mode)
	}

	st := new(runtimeState)
	var initCompleted bool
	defer func() {
		if !initCompleted {
			st.initCleanups.runAll()
		}
		st.defers.runAll()
	}()

	if err := initObservability(ctx, cfg, st); err != nil {
		return err
	}
	if err := initCoreStorage(ctx, cfg, st); err != nil {
		return err
	}
	if err := initBackgroundWorkers(cfg, st); err != nil {
		return err
	}
	if err := initIngestComponents(ctx, cfg, st); err != nil {
		return err
	}
	if err := initHTTPServers(ctx, cfg, st); err != nil {
		return err
	}

	g, gCtx := errgroup.WithContext(ctx)
	workerCtx, workerCancel := context.WithCancel(context.WithoutCancel(gCtx))
	defer workerCancel()

	if err := startWorkers(workerCtx, g, st); err != nil {
		return err
	}
	initCompleted = true

	g.Go(func() error {
		<-gCtx.Done()
		executeGracefulDrain(ctx, cfg, st, workerCancel)
		return nil
	})

	if waitErr := g.Wait(); waitErr != nil {
		return waitErr
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return ctx.Err()
	}
	return nil
}

type cleanupStack struct {
	fns []func()
}

func (s *cleanupStack) push(fn func()) {
	s.fns = append(s.fns, fn)
}

func (s *cleanupStack) runAll() {
	for _, fn := range slices.Backward(s.fns) {
		fn()
	}
}

type runtimeState struct {
	metricsReg    *prometheus.Registry
	logger        *zap.Logger
	metrics       *telemetry.Metrics
	stopTracer    func(context.Context)
	dbPool        *pgxpool.Pool
	repo          *postgres.Repo
	rdb           *redis.Client
	cb            *admission.CircuitBreaker
	admEngine     *admission.RedisEngine
	eventProducer *kafka.FranzProducer
	ingestHandler *grpcservice.IngestHandler
	grpcSrv       *grpcservice.Server
	reconciler    *admission.Reconciler
	lagChecker    *kafka.AdminLagChecker
	closerDaemon  *closer.Daemon
	consumer      *kafka.FranzConsumer
	telemetrySrv  *telemetry.Server
	pprofSrv      *telemetry.PprofServer
	grpcAddr      string
	initCleanups  cleanupStack
	defers        cleanupStack
	closerCfg     closer.Config
}

func initObservability(ctx context.Context, cfg *config.Config, st *runtimeState) error {
	logger, err := telemetry.NewLogger(cfg.Telemetry.LogLevel)
	if err != nil {
		return fmt.Errorf("failed initializing logger: %w", err)
	}
	st.logger = logger
	st.defers.push(func() {
		if syncErr := telemetry.SyncLogger(logger); syncErr != nil {
			_, _ = fmt.Fprintf(os.Stderr, loggerSyncErrFormat, syncErr)
		}
	})

	tuneNofileLimit(logger)
	if limit, memErr := CalibrateMemoryLimit(); memErr != nil {
		logger.Warn("failed to calibrate cgroup memory limit", zap.Error(memErr))
	} else if limit > 0 && limit < math.MaxInt64 {
		logger.Info("memory limit calibrated", zap.Int64("gomemlimit_bytes", limit))
	}

	logger.Info("starting lateledger server",
		zap.String("mode", cfg.Mode),
		zap.Int("grpc_port", cfg.Server.GRPCPort),
		zap.Int("metrics_port", cfg.Server.MetricsPort),
		zap.String("db_url", cfg.SanitizedDatabaseURL()))

	metricsReg := prometheus.NewRegistry()
	metricsReg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		collectors.NewBuildInfoCollector(),
	)
	st.metricsReg = metricsReg
	st.metrics = telemetry.NewMetrics(metricsReg)

	_, shutdownTracer, tracerErr := telemetry.InitTracer(ctx, telemetry.TracerConfig{
		ServiceName:  cfg.Telemetry.ServiceName,
		Environment:  cfg.Telemetry.Environment,
		OTLPEndpoint: cfg.Telemetry.OTLPEndpoint,
	})
	if tracerErr != nil {
		return fmt.Errorf("failed initializing tracer provider: %w", tracerErr)
	}
	var tracerOnce sync.Once
	st.stopTracer = func(parentCtx context.Context) {
		tracerOnce.Do(func() {
			if shutdownTracer != nil {
				shutdownCtx, cancel := context.WithTimeout(parentCtx, defaultComponentShutdownTimeout)
				defer cancel()
				if shutdownErr := shutdownTracer(shutdownCtx); shutdownErr != nil {
					logger.Warn("failed to shutdown tracer provider", zap.Error(shutdownErr))
				}
			}
		})
	}
	st.initCleanups.push(func() {
		st.stopTracer(context.WithoutCancel(ctx))
	})
	return nil
}

func openDatabasePool(ctx context.Context, cfg *config.Config, logger *zap.Logger) (*pgxpool.Pool, error) {
	pgxCfg, err := pgxpool.ParseConfig(cfg.Database.URL)
	if err != nil {
		if logger != nil {
			logger.Error("failed to parse database url", zap.String("db_url", cfg.SanitizedDatabaseURL()))
		}
		return nil, errors.New("failed to parse database url: invalid database configuration")
	}
	pgxCfg.MaxConns = cfg.Database.MaxConns
	pgxCfg.MinConns = cfg.Database.MinConns
	pgxCfg.MaxConnLifetime = cfg.Database.MaxConnLifetime
	pgxCfg.MaxConnLifetimeJitter = postgres.DefaultMaxConnLifetimeJitter
	pgxCfg.MaxConnIdleTime = cfg.Database.MaxConnIdleTime
	pgxCfg.PingTimeout = postgres.DefaultPingTimeout

	dbPool, err := pgxpool.NewWithConfig(ctx, pgxCfg)
	if err != nil {
		return nil, postgres.SanitizeConnError("failed to create pgxpool", err, pgxCfg.ConnConfig.Password)
	}
	return dbPool, nil
}

func initCoreStorage(ctx context.Context, cfg *config.Config, st *runtimeState) error {
	dbPool, err := openDatabasePool(ctx, cfg, st.logger)
	if err != nil {
		return err
	}
	st.dbPool = dbPool
	st.repo = postgres.NewRepository(dbPool)
	st.defers.push(dbPool.Close)
	return nil
}

func initBackgroundWorkers(cfg *config.Config, st *runtimeState) error {
	closerCfg := closer.DefaultConfig()
	closerCfg.PollInterval = cfg.Closer.Interval
	closerCfg.GracePeriod = cfg.Closer.WatermarkLag
	closerCfg.BatchSize = cfg.Closer.BatchSize
	st.closerCfg = closerCfg

	if cfg.Mode == config.ModeAll || cfg.Mode == config.ModeCloser {
		adminCfg := kafka.DefaultAdminConfig()
		adminCfg.Brokers = cfg.Kafka.Brokers
		adminCfg.ConsumerGroup = cfg.Kafka.ConsumerGroup
		adminCfg.Topic = cfg.Kafka.Topic
		lagChecker, lagErr := kafka.NewAdminLagChecker(adminCfg, st.logger)
		if lagErr != nil {
			return fmt.Errorf("failed to initialize kafka lag checker: %w", lagErr)
		}
		lagChecker.SetMetrics(st.metrics)
		st.lagChecker = lagChecker
		st.defers.push(func() {
			if closeErr := lagChecker.Close(); closeErr != nil {
				st.logger.Warn("failed to close kafka lag checker", zap.Error(closeErr))
			}
		})

		closerDaemon, closerErr := closer.NewDaemon(closerCfg, st.repo, newLagCheckerAdapter(lagChecker), st.logger)
		if closerErr != nil {
			return fmt.Errorf("failed to initialize window closer daemon: %w", closerErr)
		}
		closerDaemon.SetMetrics(st.metrics)
		st.closerDaemon = closerDaemon
	}

	if cfg.Mode == config.ModeAll || cfg.Mode == config.ModeConsumer {
		consumerCfg := kafka.DefaultConsumerConfig()
		consumerCfg.Brokers = cfg.Kafka.Brokers
		consumerCfg.Topic = cfg.Kafka.Topic
		consumerCfg.ConsumerGroup = cfg.Kafka.ConsumerGroup
		consumerCfg.ClientID = cfg.Kafka.ClientID
		consumerCfg.CommitTimeout = cfg.Kafka.CommitTimeout
		consumerCfg.DrainGracePeriod = cfg.Server.ShutdownTimeout
		inboxProcessor := kafka.NewBatchProcessor(st.repo, kafka.NewJSONCodec(), cfg.Kafka.ConsumerGroup, cfg.Kafka.Topic)
		inboxProcessor.SetMetrics(st.metrics)
		consumer, err := kafka.NewConsumer(consumerCfg, st.repo, inboxProcessor, st.logger)
		if err != nil {
			return fmt.Errorf("failed to initialize kafka consumer: %w", err)
		}
		consumer.SetMetrics(st.metrics)
		st.consumer = consumer
	}

	return nil
}

func initIngestComponents(ctx context.Context, cfg *config.Config, st *runtimeState) error {
	if cfg.Mode != config.ModeAll && cfg.Mode != config.ModeIngest {
		return nil
	}

	rdb := redis.NewClient(new(redis.Options{
		Addr:                  cfg.Redis.Addr,
		Password:              cfg.Redis.Password,
		DB:                    cfg.Redis.DB,
		DialTimeout:           cfg.Redis.DialTimeout,
		ReadTimeout:           cfg.Redis.ReadTimeout,
		WriteTimeout:          cfg.Redis.WriteTimeout,
		PoolSize:              cfg.Redis.PoolSize,
		ContextTimeoutEnabled: true,
	}))
	st.rdb = rdb
	st.defers.push(func() {
		if closeErr := rdb.Close(); closeErr != nil {
			st.logger.Warn("failed to close redis client", zap.Error(closeErr))
		}
	})

	cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{})
	cb.SetOnStateChange(func(s admission.State) {
		st.metrics.SetCircuitBreakerState(telemetry.ResourceRedis, int(s))
	})
	st.cb = cb

	admEngine := admission.NewEngine(rdb, st.repo, cb, admission.EngineConfig{
		Timeout: cfg.Redis.EngineTimeout,
	})
	admEngine.SetMetrics(st.metrics)
	st.admEngine = admEngine

	reqAcks, acksErr := kafka.ParseRequiredAcks(cfg.Kafka.ProducerAcks)
	if acksErr != nil {
		return fmt.Errorf("invalid kafka producer configuration: %w", acksErr)
	}
	producerCfg := kafka.DefaultProducerConfig()
	producerCfg.Brokers = cfg.Kafka.Brokers
	producerCfg.Topic = cfg.Kafka.Topic
	producerCfg.ClientID = cfg.Kafka.ClientID
	producerCfg.RequiredAcks = reqAcks

	eventProducer, err := kafka.NewFranzProducer(producerCfg, kafka.NewJSONCodec())
	if err != nil {
		return fmt.Errorf("failed to create kafka producer: %w", err)
	}
	eventProducer.SetMetrics(st.metrics)
	st.eventProducer = eventProducer
	st.defers.push(func() {
		if closeErr := eventProducer.Close(); closeErr != nil {
			st.logger.Warn("failed to close kafka producer", zap.Error(closeErr))
		}
	})

	idemCoordinator := newIdempotencyCoordinatorAdapter(admEngine)
	handlerCfg := grpcservice.DefaultHandlerConfig()
	handlerCfg.MaxStreamBatch = cfg.Server.MaxStreamBatch
	ingestHandler := grpcservice.NewIngestHandlerWithConfig(
		newQuotaAdmitterAdapter(admEngine),
		newUsageEventProducerAdapter(eventProducer),
		newActiveWindowReaderAdapter(st.repo),
		idemCoordinator,
		st.logger,
		handlerCfg,
	)
	ingestHandler.SetMetrics(st.metrics)
	st.ingestHandler = ingestHandler

	closerHandler := grpcservice.NewCloserHandler(newWindowCloserAdapter(st.repo, st.closerDaemon, st.closerCfg))
	quotaHandler := grpcservice.NewQuotaHandler(newQuotaTopUpperAdapter(st.repo), idemCoordinator)
	queryHandler := grpcservice.NewQueryHandler(newBalanceReaderAdapter(st.repo, st.rdb, st.cb))
	st.grpcAddr = net.JoinHostPort(cfg.Server.Host, strconv.Itoa(cfg.Server.GRPCPort))
	grpcSrvCfg := buildGRPCServerConfig(cfg, st.grpcAddr, closerHandler, quotaHandler, queryHandler)
	grpcSrv, err := grpcservice.NewServerWithConfig(ctx, st.grpcAddr, ingestHandler, st.logger, grpcSrvCfg)
	if err != nil {
		return fmt.Errorf("failed to initialize gRPC server: %w", err)
	}
	st.grpcSrv = grpcSrv
	st.initCleanups.push(grpcSrv.Stop)

	st.reconciler = admission.NewReconciler(admEngine, admission.ReconcilerConfig{
		Outbox: st.repo,
	})
	return nil
}

func buildHealthCheckers(st *runtimeState) []telemetry.HealthChecker {
	healthCheckers := make([]telemetry.HealthChecker, 0, 2)
	healthCheckers = append(healthCheckers, telemetry.HealthCheckFunc{
		CheckName: telemetry.ResourcePostgres,
		Func: func(checkCtx context.Context) error {
			return st.dbPool.Ping(checkCtx)
		},
	})
	if st.rdb != nil && st.cb != nil {
		healthCheckers = append(healthCheckers, telemetry.HealthCheckFunc{
			CheckName: telemetry.ResourceRedis,
			Func: func(checkCtx context.Context) error {
				if st.cb.PeekState() == admission.StateOpen {
					return nil
				}
				return st.rdb.Ping(checkCtx).Err()
			},
		})
	}
	return healthCheckers
}

func initHTTPServers(ctx context.Context, cfg *config.Config, st *runtimeState) error {
	healthCheckers := buildHealthCheckers(st)

	telemetrySrv, err := telemetry.NewServer(ctx, cfg.Server.Host, cfg.Server.MetricsPort, st.metricsReg, healthCheckers, st.logger)
	if err != nil {
		return fmt.Errorf("failed to initialize telemetry server: %w", err)
	}
	st.telemetrySrv = telemetrySrv
	st.initCleanups.push(func() {
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultComponentShutdownTimeout)
		defer cancel()
		if shutdownErr := telemetrySrv.Shutdown(shutdownCtx); shutdownErr != nil {
			st.logger.Warn("failed to shutdown telemetry server", zap.Error(shutdownErr))
		}
	})

	if cfg.Telemetry.PprofEnabled {
		pprofSrv, pErr := telemetry.NewPprofServer(ctx, cfg.Telemetry.PprofAddr, st.logger)
		if pErr != nil {
			return fmt.Errorf("failed to initialize pprof server: %w", pErr)
		}
		st.pprofSrv = pprofSrv
		st.initCleanups.push(func() {
			drainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultComponentShutdownTimeout)
			defer cancel()
			if shutdownErr := pprofSrv.Shutdown(drainCtx); shutdownErr != nil {
				st.logger.Warn("failed to shutdown pprof server", zap.Error(shutdownErr))
			}
		})
	}

	return nil
}

func startWorkers(workerCtx context.Context, g *errgroup.Group, st *runtimeState) error {
	if st.reconciler != nil {
		if startErr := st.reconciler.Start(workerCtx); startErr != nil {
			return fmt.Errorf("failed to start admission reconciler: %w", startErr)
		}
		st.defers.push(func() {
			if stopErr := st.reconciler.Stop(); stopErr != nil {
				st.logger.Warn("failed to stop admission reconciler", zap.Error(stopErr))
			}
		})
	}

	g.Go(func() error {
		if startErr := st.telemetrySrv.Start(); startErr != nil {
			return fmt.Errorf("telemetry server error: %w", startErr)
		}
		return nil
	})

	if st.pprofSrv != nil {
		g.Go(func() error {
			if startErr := st.pprofSrv.Start(); startErr != nil {
				return fmt.Errorf("pprof server error: %w", startErr)
			}
			return nil
		})
	}

	if st.grpcSrv != nil {
		g.Go(func() error {
			st.logger.Info("starting gRPC ingest server", zap.String("addr", st.grpcAddr))
			if serveErr := st.grpcSrv.Serve(); serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
				return fmt.Errorf("grpc serve error: %w", serveErr)
			}
			return nil
		})
	}

	if st.consumer != nil {
		g.Go(func() error {
			st.logger.Info("starting kafka consumer inbox processor")
			if startErr := st.consumer.Start(workerCtx); startErr != nil && !errors.Is(startErr, context.Canceled) {
				return fmt.Errorf("consumer processor error: %w", startErr)
			}
			return nil
		})
	}

	if st.closerDaemon != nil {
		g.Go(func() error {
			st.logger.Info("starting window closer daemon runner")
			if startErr := st.closerDaemon.Start(workerCtx); startErr != nil && !errors.Is(startErr, context.Canceled) {
				return fmt.Errorf("closer daemon error: %w", startErr)
			}
			return nil
		})
	}

	return nil
}

func drainGRPCServer(baseCtx context.Context, budget time.Duration, st *runtimeState) {
	if st.grpcSrv == nil {
		return
	}
	grpcCtx, grpcCancel := context.WithTimeout(baseCtx, budget)
	defer grpcCancel()

	stopDone := make(chan struct{})
	go func() {
		st.grpcSrv.GracefulStop()
		close(stopDone)
	}()

	select {
	case <-stopDone:
		st.logger.Info("gRPC ingress stopped and in-flight RPCs drained cleanly")
	case <-grpcCtx.Done():
		st.logger.Warn("drain timeout: force-stopping gRPC server")
		st.grpcSrv.Stop()
		<-stopDone
	}
}

func drainIngestAndReconciler(baseCtx context.Context, budget time.Duration, st *runtimeState) {
	if st.ingestHandler != nil {
		ingestCtx, ingestCancel := context.WithTimeout(baseCtx, budget)
		if drainErr := st.ingestHandler.Drain(ingestCtx); drainErr != nil {
			st.logger.Warn("failed to drain in-flight ingest requests", zap.Error(drainErr))
		} else {
			st.logger.Info("in-flight ingest requests drained")
		}
		ingestCancel()
	}

	if st.reconciler != nil {
		if stopErr := st.reconciler.Stop(); stopErr != nil {
			st.logger.Warn("failed to stop admission reconciler", zap.Error(stopErr))
		} else {
			st.logger.Info("admission reconciler stopped")
		}
	}
}

func stopKafkaAndCloser(baseCtx context.Context, st *runtimeState, workerCancel context.CancelFunc) {
	if st.eventProducer != nil {
		flushCtx, flushCancel := context.WithTimeout(baseCtx, defaultKafkaFlushTimeout)
		if flushErr := st.eventProducer.Flush(flushCtx); flushErr != nil {
			st.logger.Error("failed to flush kafka producer", zap.Error(flushErr))
		} else {
			st.logger.Info("kafka producer buffer flushed")
		}
		flushCancel()
	}

	if st.consumer != nil {
		if stopErr := st.consumer.Stop(); stopErr != nil {
			st.logger.Warn("failed to stop kafka consumer", zap.Error(stopErr))
		} else {
			st.logger.Info("kafka consumer stopped and offsets committed")
		}
	}

	if st.closerDaemon != nil {
		if stopErr := st.closerDaemon.Stop(); stopErr != nil {
			st.logger.Warn("failed to stop window closer daemon", zap.Error(stopErr))
		} else {
			st.logger.Info("window closer daemon stopped")
		}
	}

	workerCancel()
}

func shutdownObservability(baseCtx context.Context, st *runtimeState) {
	if st.pprofSrv != nil {
		pprofCtx, pprofCancel := context.WithTimeout(baseCtx, defaultComponentShutdownTimeout)
		if shutdownErr := st.pprofSrv.Shutdown(pprofCtx); shutdownErr != nil {
			st.logger.Warn("failed to shutdown pprof server", zap.Error(shutdownErr))
		}
		pprofCancel()
	}

	if st.telemetrySrv != nil {
		metricsCtx, metricsCancel := context.WithTimeout(baseCtx, defaultComponentShutdownTimeout)
		if shutdownErr := st.telemetrySrv.Shutdown(metricsCtx); shutdownErr != nil {
			st.logger.Warn("failed to shutdown telemetry server", zap.Error(shutdownErr))
		}
		metricsCancel()
	}

	if st.stopTracer != nil {
		st.stopTracer(baseCtx)
	}
}

func executeGracefulDrain(ctx context.Context, cfg *config.Config, st *runtimeState, workerCancel context.CancelFunc) {
	st.logger.Info("SIGTERM/SIGINT intercepted; executing 8-phase ordered drain sequence (INV-11)...")

	drainTimeout := cfg.Server.ShutdownTimeout
	if drainTimeout <= 0 {
		drainTimeout = config.DefaultShutdownTimeout
	}
	grpcBudget := drainTimeout
	if drainTimeout > defaultKafkaFlushTimeout {
		grpcBudget = max(drainTimeout/2, drainTimeout-defaultKafkaFlushTimeout)
	}
	baseCtx := context.WithoutCancel(ctx)
	drainStart := time.Now()

	drainGRPCServer(baseCtx, grpcBudget, st)
	remainingBudget := drainTimeout - time.Since(drainStart)
	if remainingBudget <= 0 {
		remainingBudget = defaultComponentShutdownTimeout
	}
	ingestBudget := min(remainingBudget, grpcservice.DefaultSingleflightTimeout)
	drainIngestAndReconciler(baseCtx, ingestBudget, st)
	stopKafkaAndCloser(baseCtx, st, workerCancel)
	shutdownObservability(baseCtx, st)

	st.logger.Info("telemetry server and tracer stopped")
	st.logger.Info("all shutdown phases completed successfully (INV-11)")
}
