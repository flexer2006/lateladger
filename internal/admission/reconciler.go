package admission

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
	"uuid"

	"github.com/flexer2006/lateledger/internal/domain"
)

const (
	DefaultReconcilerInterval = 30 * time.Second
	defaultOutboxBatchLimit   = 128
)

var errReconcilerAlreadyRunning = errors.New("reconciler is already running")

type Rehydrator interface {
	RehydrateQuota(ctx context.Context, tenantID uuid.UUID, accountID string, meterID string) error
}

type InvalidationOutboxStore interface {
	ClaimPendingInvalidations(ctx context.Context, limit int) ([]domain.InvalidationOutboxEntry, error)
	MarkInvalidationProcessed(ctx context.Context, tenantID, outboxID uuid.UUID) error
	RecordInvalidationFailure(ctx context.Context, tenantID, outboxID uuid.UUID, errMsg string) error
}

type ReconcilerConfig struct {
	Outbox     InvalidationOutboxStore
	Interval   time.Duration
	BatchLimit int
}

type Reconciler struct {
	rehydrator     Rehydrator
	outbox         InvalidationOutboxStore
	stopCh, doneCh chan struct{}
	interval       time.Duration
	batchLimit     int
	mu             sync.Mutex
	running        bool
}

func NewReconciler(rehydrator Rehydrator, cfg ReconcilerConfig) *Reconciler {
	interval := cfg.Interval
	if interval <= 0 {
		interval = DefaultReconcilerInterval
	}
	batchLimit := cfg.BatchLimit
	if batchLimit <= 0 {
		batchLimit = defaultOutboxBatchLimit
	}

	return new(Reconciler{
		rehydrator: rehydrator,
		outbox:     cfg.Outbox,
		interval:   interval,
		batchLimit: batchLimit,
	})
}

func (r *Reconciler) Start(ctx context.Context) error {
	r.mu.Lock()
	if r.running {
		r.mu.Unlock()
		return errReconcilerAlreadyRunning
	}
	r.running = true
	r.stopCh = make(chan struct{})
	r.doneCh = make(chan struct{})
	r.mu.Unlock()

	go r.run(ctx)
	return nil
}

func (r *Reconciler) Stop() error {
	r.mu.Lock()
	if !r.running {
		r.mu.Unlock()
		return nil
	}
	close(r.stopCh)
	r.mu.Unlock()

	<-r.doneCh

	r.mu.Lock()
	r.running = false
	r.mu.Unlock()
	return nil
}

func (r *Reconciler) run(ctx context.Context) {
	defer close(r.doneCh)

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-r.stopCh:
			return
		case <-ticker.C:
			_ = r.ReconcileOutboxSync(ctx)
		}
	}
}

func (r *Reconciler) ReconcileOutboxSync(ctx context.Context) error {
	r.mu.Lock()
	outbox := r.outbox
	limit := r.batchLimit
	r.mu.Unlock()

	if outbox == nil {
		return nil
	}

	entries, err := outbox.ClaimPendingInvalidations(ctx, limit)
	if err != nil {
		return fmt.Errorf("claim pending invalidations: %w", err)
	}

	var errs []error
	for _, entry := range entries {
		if ctx.Err() != nil {
			break
		}
		if rehErr := r.rehydrator.RehydrateQuota(ctx, entry.TenantID, entry.AccountID, entry.MeterID); rehErr != nil {
			if recErr := outbox.RecordInvalidationFailure(ctx, entry.TenantID, entry.OutboxID, rehErr.Error()); recErr != nil {
				errs = append(errs, fmt.Errorf("record outbox failure %s: %w", entry.OutboxID, recErr))
			}
			errs = append(errs, fmt.Errorf("outbox %s (%s/%s/%s) failed: %w", entry.OutboxID, entry.TenantID, entry.AccountID, entry.MeterID, rehErr))
			continue
		}
		if markErr := outbox.MarkInvalidationProcessed(ctx, entry.TenantID, entry.OutboxID); markErr != nil {
			errs = append(errs, fmt.Errorf("mark outbox processed %s: %w", entry.OutboxID, markErr))
		}
	}
	return errors.Join(errs...)
}
