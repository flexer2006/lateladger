package closer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
	"uuid"

	"go.uber.org/zap"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

const (
	DefaultPollInterval        = 10 * time.Second
	DefaultGracePeriod         = 15 * time.Minute
	DefaultMaxRetries          = 5
	DefaultBatchSize           = 500
	DefaultInitialRetryBackoff = 50 * time.Millisecond
	DefaultMaxRetryBackoff     = 2 * time.Second
	retryBackoffMultiplier     = 2

	logFieldPollInterval = "poll_interval"
	logFieldGracePeriod  = "grace_period"
	logFieldTenantID     = "tenant_id"
	logFieldWindowID     = "window_id"
	logFieldEndTime      = "end_time"
	logFieldWatermark    = "watermark"
	logFieldLag          = "lag"
	logFieldSnapshotID   = "snapshot_id"
	logFieldChecksum     = "checksum"
	logFieldTotalAmount  = "total_amount"
	logFieldEventCount   = "event_count"
	logFieldAttempt      = "attempt"
	logFieldBackoff      = "backoff"
)

var (
	errNonPositivePollInterval   = errors.New("poll interval must be positive")
	errNonPositiveGracePeriod    = errors.New("grace period must be positive")
	errNegativeMaxRetries        = errors.New("max retries must be non-negative")
	errNonPositiveBatchSize      = errors.New("batch size must be positive")
	errNonPositiveInitialBackoff = errors.New("initial retry backoff must be positive")
	errInvalidMaxRetryBackoff    = errors.New("max retry backoff must not be less than initial retry backoff")
	errNilRepository             = errors.New("closer repository cannot be nil")
	errInvalidTenantID           = errors.New("tenant id must not be nil")
	errEmptyWindowID             = errors.New("window id must not be empty")
)

type Config struct {
	PollInterval, GracePeriod, InitialRetryBackoff, MaxRetryBackoff time.Duration
	MaxRetries, BatchSize                                           int
}

func DefaultConfig() Config {
	return Config{
		PollInterval:        DefaultPollInterval,
		GracePeriod:         DefaultGracePeriod,
		MaxRetries:          DefaultMaxRetries,
		BatchSize:           DefaultBatchSize,
		InitialRetryBackoff: DefaultInitialRetryBackoff,
		MaxRetryBackoff:     DefaultMaxRetryBackoff,
	}
}

func (c Config) Validate() error {
	for _, check := range [...]struct {
		err     error
		invalid bool
	}{
		{err: errNonPositivePollInterval, invalid: c.PollInterval <= 0},
		{err: errNonPositiveGracePeriod, invalid: c.GracePeriod <= 0},
		{err: errNegativeMaxRetries, invalid: c.MaxRetries < 0},
		{err: errNonPositiveBatchSize, invalid: c.BatchSize <= 0},
		{err: errNonPositiveInitialBackoff, invalid: c.InitialRetryBackoff <= 0},
		{err: errInvalidMaxRetryBackoff, invalid: c.MaxRetryBackoff < c.InitialRetryBackoff},
	} {
		if check.invalid {
			return check.err
		}
	}
	return nil
}

type LagChecker interface {
	GetConsumerLag(ctx context.Context) (int64, error)
}

type ZeroLagChecker struct{}

func (ZeroLagChecker) GetConsumerLag(_ context.Context) (int64, error) {
	return 0, nil
}

type Repository interface {
	GetExpiredOpenWindows(ctx context.Context, asOf time.Time) ([]*domain.BillingWindow, error)
	TransitionToClosing(ctx context.Context, tenantID uuid.UUID, windowID string) error
	GetClosingWindows(ctx context.Context, asOf time.Time) ([]*domain.BillingWindow, error)
	CloseWindowSerializable(ctx context.Context, tenantID uuid.UUID, windowID string) ([]*domain.WindowSnapshot, error)
}

type Daemon struct {
	repo           Repository
	lagChecker     LagChecker
	logger         *zap.Logger
	metrics        *telemetry.Metrics
	stopCh, doneCh chan struct{}
	cfg            Config
	stopOnce       sync.Once
}

func (d *Daemon) SetMetrics(m *telemetry.Metrics) {
	d.metrics = m
}

func NewDaemon(cfg Config, repo Repository, lagChecker LagChecker, logger *zap.Logger) (*Daemon, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid closer config: %w", err)
	}
	if repo == nil {
		return nil, errNilRepository
	}
	if logger == nil {
		logger = zap.NewNop()
	}
	if lagChecker == nil {
		lagChecker = ZeroLagChecker{}
	}
	return new(Daemon{
		cfg:        cfg,
		repo:       repo,
		lagChecker: lagChecker,
		logger:     logger,
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
	}), nil
}

func (d *Daemon) Start(ctx context.Context) error {
	defer close(d.doneCh)

	d.logger.Info("starting window closer daemon",
		zap.Duration(logFieldPollInterval, d.cfg.PollInterval),
		zap.Duration(logFieldGracePeriod, d.cfg.GracePeriod))

	ticker := time.NewTicker(d.cfg.PollInterval)
	defer ticker.Stop()

	if _, err := d.EvaluateAndCloseWindows(ctx, time.Now().UTC()); err != nil && !errors.Is(err, context.Canceled) {
		d.logger.Error("initial window evaluation failed", zap.Error(err))
	}

	for {
		select {
		case <-ctx.Done():
			d.logger.Info("context canceled; shutting down window closer daemon (INV-11)")
			return ctx.Err()
		case <-d.stopCh:
			d.logger.Info("stop signal received; shutting down window closer daemon (INV-11)")
			return nil
		case tick := <-ticker.C:
			if _, err := d.EvaluateAndCloseWindows(ctx, tick.UTC()); err != nil && !errors.Is(err, context.Canceled) {
				d.logger.Error("window evaluation cycle failed", zap.Error(err))
			}
		}
	}
}

func (d *Daemon) Stop() error {
	d.stopOnce.Do(func() {
		close(d.stopCh)
	})
	<-d.doneCh
	return nil
}

func (d *Daemon) EvaluateAndCloseWindows(ctx context.Context, now time.Time) ([]*domain.WindowSnapshot, error) {
	start := time.Now()
	defer func() {
		d.metrics.ObserveCloserEvaluation(time.Since(start))
	}()
	now = now.UTC()
	log := telemetry.LoggerWithContext(ctx, d.logger)

	batchLimit := d.cfg.BatchSize

	expired, err := d.repo.GetExpiredOpenWindows(ctx, now)
	if err != nil {
		return nil, fmt.Errorf("phase A error querying expired open windows: %w", err)
	}
	if len(expired) > batchLimit {
		expired = expired[:batchLimit]
	}

	for _, w := range expired {
		if tErr := d.repo.TransitionToClosing(ctx, w.TenantID, w.WindowID); tErr != nil {
			log.Error("phase A: failed transitioning window to pending_close",
				zap.Stringer(logFieldTenantID, w.TenantID), zap.String(logFieldWindowID, w.WindowID), zap.Error(tErr))
			continue
		}
		log.Info("phase A: window transitioned to pending_close",
			zap.Stringer(logFieldTenantID, w.TenantID), zap.String(logFieldWindowID, w.WindowID), zap.Time(logFieldEndTime, w.EndTime))
	}

	closing, err := d.repo.GetClosingWindows(ctx, now)
	if err != nil {
		return nil, fmt.Errorf("phase B error querying closing windows: %w", err)
	}
	if len(closing) > batchLimit {
		closing = closing[:batchLimit]
	}

	var closedSnapshots []*domain.WindowSnapshot
	var maxClosureLag time.Duration
	for _, w := range closing {
		watermark := w.WatermarkTime
		if watermark.IsZero() {
			watermark = w.EndTime.Add(d.cfg.GracePeriod)
		}

		if now.Before(watermark) {
			log.Debug("phase B: watermark delay active; skipping window",
				zap.Stringer(logFieldTenantID, w.TenantID), zap.String(logFieldWindowID, w.WindowID), zap.Time(logFieldWatermark, watermark))
			continue
		}

		if lag := now.Sub(watermark); lag > maxClosureLag {
			maxClosureLag = lag
		}

		lag, lagErr := d.lagChecker.GetConsumerLag(ctx)
		if lagErr != nil {
			log.Warn("phase B: failed to check consumer lag; skipping window",
				zap.Stringer(logFieldTenantID, w.TenantID), zap.String(logFieldWindowID, w.WindowID), zap.Error(lagErr))
			continue
		}
		if lag > 0 {
			drainDeadline := watermark.Add(d.cfg.GracePeriod)
			if !w.EndTime.IsZero() {
				drainDeadline = w.EndTime.Add(2 * d.cfg.GracePeriod)
			}
			if !now.Before(drainDeadline) {
				d.metrics.IncCloserDrainLagHigh()
				log.Warn("phase B: consumer lag exceeded 2x grace period; delaying window closure",
					zap.Stringer(logFieldTenantID, w.TenantID), zap.String(logFieldWindowID, w.WindowID),
					zap.Int64(logFieldLag, lag), zap.Duration(logFieldGracePeriod, d.cfg.GracePeriod))
			} else {
				log.Info("phase B: consumer lag > 0; postponing window closure",
					zap.Stringer(logFieldTenantID, w.TenantID), zap.String(logFieldWindowID, w.WindowID), zap.Int64(logFieldLag, lag))
			}
			continue
		}

		snaps, closeErr := d.CloseWindow(ctx, w.TenantID, w.WindowID)
		if closeErr != nil {
			log.Error("phase B: failed closing window",
				zap.Stringer(logFieldTenantID, w.TenantID), zap.String(logFieldWindowID, w.WindowID), zap.Error(closeErr))
			continue
		}

		if len(snaps) == 0 {
			log.Info("phase B: empty window sealed and closed successfully (INV-08)",
				zap.Stringer(logFieldTenantID, w.TenantID), zap.String(logFieldWindowID, w.WindowID))
		}
		for _, snap := range snaps {
			if snap != nil {
				log.Info("phase B: window closed and snapshot sealed successfully (INV-08)",
					zap.Stringer(logFieldTenantID, w.TenantID), zap.String(logFieldWindowID, w.WindowID),
					zap.Stringer(logFieldSnapshotID, snap.SnapshotID), zap.String(logFieldChecksum, snap.PayloadChecksum),
					zap.Int64(logFieldTotalAmount, snap.TotalAmount), zap.Int64(logFieldEventCount, snap.EventCount))
				closedSnapshots = append(closedSnapshots, snap)
			}
		}
	}

	d.metrics.SetWindowClosureLag(maxClosureLag)

	return closedSnapshots, nil
}

func (d *Daemon) CloseWindow(ctx context.Context, tenantID uuid.UUID, windowID string) ([]*domain.WindowSnapshot, error) {
	if d == nil {
		return nil, errNilRepository
	}
	return closeWindowWithRetry(ctx, d.repo, d.cfg, d.metrics, d.logger, tenantID, windowID)
}

func CloseWindow(ctx context.Context, repo Repository, cfg Config, tenantID uuid.UUID, windowID string) ([]*domain.WindowSnapshot, error) {
	return closeWindowWithRetry(ctx, repo, cfg, nil, zap.NewNop(), tenantID, windowID)
}

func closeWindowWithRetry(
	ctx context.Context,
	repo Repository,
	cfg Config,
	metrics *telemetry.Metrics,
	logger *zap.Logger,
	tenantID uuid.UUID,
	windowID string,
) ([]*domain.WindowSnapshot, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid closer config: %w", err)
	}
	if repo == nil {
		return nil, errNilRepository
	}
	if tenantID == uuid.Nil() {
		return nil, errInvalidTenantID
	}
	if windowID == "" {
		return nil, errEmptyWindowID
	}
	if logger == nil {
		logger = zap.NewNop()
	}

	backoff := cfg.InitialRetryBackoff
	var lastErr error
	log := telemetry.LoggerWithContext(ctx, logger)

	for attempt := range cfg.MaxRetries + 1 {
		if attempt > 0 {
			metrics.IncCloserRetries()
			log.Warn("retrying window closure after serialization conflict",
				zap.Stringer(logFieldTenantID, tenantID), zap.String(logFieldWindowID, windowID),
				zap.Int(logFieldAttempt, attempt), zap.Duration(logFieldBackoff, backoff))

			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}

			backoff = min(backoff*retryBackoffMultiplier, cfg.MaxRetryBackoff)
		}

		snaps, err := repo.CloseWindowSerializable(ctx, tenantID, windowID)
		if err == nil {
			metrics.IncCloserWindowsClosed()
			return snaps, nil
		}

		lastErr = err
		if !postgres.IsSerializationConflict(err) {
			return nil, err
		}
	}

	return nil, fmt.Errorf("exceeded max retries (%d) closing window %s due to serialization conflicts: %w",
		cfg.MaxRetries, windowID, lastErr)
}
