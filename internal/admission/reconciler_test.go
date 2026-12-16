package admission_test

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/internal/domain"
)

type mockOutboxStore struct {
	failed    map[uuid.UUID]string
	entries   []domain.InvalidationOutboxEntry
	processed []uuid.UUID
	mu        sync.Mutex
	sticky    bool
}

func newMockOutboxStore(entries ...domain.InvalidationOutboxEntry) *mockOutboxStore {
	return new(mockOutboxStore{
		entries: entries,
		failed:  make(map[uuid.UUID]string),
	})
}

func (m *mockOutboxStore) enqueue(entries ...domain.InvalidationOutboxEntry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries = append(m.entries, entries...)
}

func (m *mockOutboxStore) ClaimPendingInvalidations(_ context.Context, limit int) ([]domain.InvalidationOutboxEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sticky {
		return append([]domain.InvalidationOutboxEntry(nil), m.entries...), nil
	}
	if limit <= 0 || len(m.entries) <= limit {
		out := append([]domain.InvalidationOutboxEntry(nil), m.entries...)
		m.entries = nil
		return out, nil
	}
	out := append([]domain.InvalidationOutboxEntry(nil), m.entries[:limit]...)
	m.entries = m.entries[limit:]
	return out, nil
}

func (m *mockOutboxStore) MarkInvalidationProcessed(_ context.Context, _ uuid.UUID, outboxID uuid.UUID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.processed = append(m.processed, outboxID)
	return nil
}

func (m *mockOutboxStore) RecordInvalidationFailure(_ context.Context, _ uuid.UUID, outboxID uuid.UUID, errMsg string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failed[outboxID] = errMsg
	return nil
}

func TestReconciler_PeriodicAndOnDemand(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9010")
		accountID := "acct-synth-rec-01"
		meterID := "meter-synth-01"

		f := newTestEngine(t, admission.CircuitBreakerConfig{}, admission.EngineConfig{})
		seedQuota(t, f.repo, quotaSeed{
			TenantID:  tenantID,
			AccountID: accountID,
			MeterID:   meterID,
			Allocated: 2000,
			Consumed:  500,
			Remaining: 1500,
			Epoch:     10,
		})

		outbox := newMockOutboxStore(domain.InvalidationOutboxEntry{
			OutboxID:    uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9110"),
			TenantID:    tenantID,
			AccountID:   accountID,
			MeterID:     meterID,
			TargetEpoch: 10,
		})

		const interval = 20 * time.Millisecond
		reconciler := admission.NewReconciler(f.engine, admission.ReconcilerConfig{
			Outbox:   outbox,
			Interval: interval,
		})

		if err := reconciler.ReconcileOutboxSync(t.Context()); err != nil {
			t.Fatalf("sync reconciliation failed: %v", err)
		}

		key := admission.QuotaKey(tenantID, accountID, meterID)
		entry, ok := f.rdb.getEntry(key)
		if !ok {
			t.Fatalf("expected Redis key to be seeded")
		}
		if entry.balance != 1500 || entry.epoch != 10 {
			t.Fatalf("expected balance=1500, epoch=10, got balance=%d, epoch=%d", entry.balance, entry.epoch)
		}

		reconciled := make(chan struct{}, 1)
		f.rdb.setOnRehydrate(func(_ string, bal, epoch int64) {
			if bal == 1200 && epoch == 11 {
				select {
				case reconciled <- struct{}{}:
				default:
				}
			}
		})

		t.Cleanup(func() { _ = reconciler.Stop() })
		if err := reconciler.Start(t.Context()); err != nil {
			t.Fatalf("reconciler.Start failed: %v", err)
		}

		synctest.Wait()

		f.repo.setBalanceRemaining(tenantID, accountID, meterID, 1200)
		f.repo.setAccountEpoch(tenantID, accountID, 11)
		outbox.enqueue(domain.InvalidationOutboxEntry{
			OutboxID:    uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9111"),
			TenantID:    tenantID,
			AccountID:   accountID,
			MeterID:     meterID,
			TargetEpoch: 11,
		})

		synctest.Sleep(interval)

		select {
		case <-reconciled:
		default:
			t.Fatal("background reconciler did not rehydrate updated balance and epoch after interval")
		}

		updatedEntry, exists := f.rdb.getEntry(key)
		if !exists {
			t.Fatalf("expected Redis key to remain present after background reconciliation")
		}

		if updatedEntry.balance != 1200 || updatedEntry.epoch != 11 {
			t.Fatalf("expected background reconciler to update Redis to balance=1200, epoch=11, got balance=%d, epoch=%d",
				updatedEntry.balance, updatedEntry.epoch)
		}

		if err := reconciler.Stop(); err != nil {
			t.Fatalf("reconciler.Stop failed: %v", err)
		}
	})
}

func TestReconciler_Synctest_PeriodicTickAndCancellation(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		const (
			interval            = 100 * time.Millisecond
			postCancelWaitTicks = 2
		)
		mockEng := new(mockEngineRehydrator)
		tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9099")
		outbox := newMockOutboxStore(domain.InvalidationOutboxEntry{
			OutboxID:  uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9199"),
			TenantID:  tenantID,
			AccountID: "acct-synth-sync-01",
			MeterID:   "meter-synth-01",
		})
		outbox.sticky = true

		reconciler := admission.NewReconciler(mockEng, admission.ReconcilerConfig{
			Outbox:   outbox,
			Interval: interval,
		})

		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)

		if err := reconciler.Start(ctx); err != nil {
			t.Fatalf("failed starting reconciler: %v", err)
		}

		synctest.Wait()
		if got := mockEng.rehydrateCount.Load(); got != 0 {
			t.Fatalf("expected 0 ticks before interval, got %d", got)
		}

		synctest.Sleep(interval)
		if got := mockEng.rehydrateCount.Load(); got != 1 {
			t.Fatalf("expected 1 tick after 1st interval, got %d", got)
		}

		synctest.Sleep(interval)
		if got := mockEng.rehydrateCount.Load(); got != 2 {
			t.Fatalf("expected 2 ticks after 2nd interval, got %d", got)
		}

		cancel()
		synctest.Wait()

		synctest.Sleep(postCancelWaitTicks * interval)
		if got := mockEng.rehydrateCount.Load(); got != 2 {
			t.Fatalf("expected still 2 ticks after cancel, got %d", got)
		}
	})
}

func TestReconciler_OutboxDrain_ProcessesAndMarksEntries(t *testing.T) {
	t.Parallel()

	tenantID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9201")
	accountID := "acct-synth-outbox-01"
	meterID := "meter-synth-01"
	okID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9210")
	badID := uuid.MustParse("018f2f45-81bc-7d43-98fe-89f5bc3a9211")

	f := newDefaultTestEngine(t)
	seedQuota(t, f.repo, quotaSeed{
		TenantID:  tenantID,
		AccountID: accountID,
		MeterID:   meterID,
		Allocated: 1000,
		Remaining: 800,
		Epoch:     5,
	})
	f.rdb.setEntry(admission.QuotaKey(tenantID, accountID, meterID), mockRedisData{
		balance: 1000,
		epoch:   1,
	})

	outbox := newMockOutboxStore(
		domain.InvalidationOutboxEntry{
			OutboxID:    okID,
			TenantID:    tenantID,
			AccountID:   accountID,
			MeterID:     meterID,
			TargetEpoch: 5,
			Reason:      "pessimistic_admit",
		},
		domain.InvalidationOutboxEntry{
			OutboxID:    badID,
			TenantID:    tenantID,
			AccountID:   "acct-missing",
			MeterID:     meterID,
			TargetEpoch: 2,
			Reason:      "pessimistic_admit",
		},
	)

	rec := admission.NewReconciler(f.engine, admission.ReconcilerConfig{
		Outbox: outbox,
	})
	err := rec.ReconcileOutboxSync(t.Context())
	if err == nil {
		t.Fatal("expected partial error when one outbox entry fails rehydration")
	}

	entry, exists := f.rdb.getEntry(admission.QuotaKey(tenantID, accountID, meterID))
	if !exists || entry.balance != 800 || entry.epoch != 5 {
		t.Fatalf("expected Redis updated to balance=800 epoch=5, got exists=%v entry=%+v", exists, entry)
	}
	if len(outbox.processed) != 1 || outbox.processed[0] != okID {
		t.Fatalf("expected processed=[%s], got %v", okID, outbox.processed)
	}
	if _, recorded := outbox.failed[badID]; !recorded {
		t.Fatalf("expected failure recorded for %s, got %v", badID, outbox.failed)
	}
}
