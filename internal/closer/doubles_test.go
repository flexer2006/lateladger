package closer

import (
	"context"
	"errors"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
)

const (
	testSynthAccountID   = "acct-synth-01"
	testSynthMeterID     = "meter-synth-01"
	testSynthMeterAltID  = "meter-synth-02"
	testCloserActor      = "closer_daemon"
	testGraceSeconds     = 900
	testPollInterval     = 20 * time.Millisecond
	testFastPollInterval = 10 * time.Millisecond
	testRetryBackoffInit = 5 * time.Millisecond
	testRetryBackoffMax  = 50 * time.Millisecond
	testMaxRetries       = 3
)

var (
	errMockWindowNotFound      = errors.New("window not found")
	errMockWindowAlreadyClosed = errors.New("window already closed")

	testDefaultWatermark = time.Date(2026, 11, 14, 12, 15, 0, 0, time.UTC)
)

type mockCloserRepo struct {
	nonRetryableErr            error
	windows                    map[string]*domain.BillingWindow
	events                     map[string][]domain.EventDigestItem
	onGetExpired               func()
	closeCalls, fail40001Count int
	mu                         sync.Mutex
}

func newMockCloserRepo() *mockCloserRepo {
	return new(mockCloserRepo{
		windows: make(map[string]*domain.BillingWindow),
		events:  make(map[string][]domain.EventDigestItem),
	})
}

func (m *mockCloserRepo) addWindow(w *domain.BillingWindow) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.windows[w.WindowID] = w
}

func (m *mockCloserRepo) addEvents(windowID string, items ...domain.EventDigestItem) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events[windowID] = append(m.events[windowID], items...)
}

func (m *mockCloserRepo) windowStatus(windowID string) domain.WindowState {
	m.mu.Lock()
	defer m.mu.Unlock()
	if w, ok := m.windows[windowID]; ok && w != nil {
		return w.Status
	}
	return ""
}

func (m *mockCloserRepo) getCloseCalls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closeCalls
}

func (m *mockCloserRepo) setFail40001Count(n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fail40001Count = n
}

func (m *mockCloserRepo) setNonRetryableErr(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nonRetryableErr = err
}

func (m *mockCloserRepo) setOnGetExpired(fn func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onGetExpired = fn
}

func (m *mockCloserRepo) GetExpiredOpenWindows(_ context.Context, asOf time.Time) ([]*domain.BillingWindow, error) {
	m.mu.Lock()
	onGetExpired := m.onGetExpired
	var expired []*domain.BillingWindow
	for w := range maps.Values(m.windows) {
		if w.Status == domain.WindowStateOpen && !w.EndTime.After(asOf) {
			expired = append(expired, new(*w))
		}
	}
	m.mu.Unlock()

	if onGetExpired != nil {
		onGetExpired()
	}
	return expired, nil
}

func (m *mockCloserRepo) TransitionToClosing(_ context.Context, _ uuid.UUID, windowID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	w, exists := m.windows[windowID]
	if !exists {
		return errMockWindowNotFound
	}
	if w.Status == domain.WindowStateOpen {
		w.Status = domain.WindowStatePendingClose
	}
	return nil
}

func (m *mockCloserRepo) GetClosingWindows(_ context.Context, asOf time.Time) ([]*domain.BillingWindow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var closing []*domain.BillingWindow
	for w := range maps.Values(m.windows) {
		if w.Status == domain.WindowStatePendingClose && !w.WatermarkTime.After(asOf) {
			closing = append(closing, new(*w))
		}
	}
	return closing, nil
}

func (m *mockCloserRepo) CloseWindowSerializable(_ context.Context, tenantID uuid.UUID, windowID string) ([]*domain.WindowSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.closeCalls++

	if m.nonRetryableErr != nil {
		return nil, m.nonRetryableErr
	}

	if m.fail40001Count > 0 {
		m.fail40001Count--
		return nil, new(pgconn.PgError{
			Code:    postgres.SQLStateSerializationFailure,
			Message: "could not serialize access due to concurrent update",
		})
	}

	w, exists := m.windows[windowID]
	if !exists {
		return nil, errMockWindowNotFound
	}
	if w.Status != domain.WindowStateOpen && w.Status != domain.WindowStatePendingClose {
		return nil, errMockWindowAlreadyClosed
	}

	items := m.events[windowID]
	checksum := domain.ComputeSnapshotChecksum(items)
	var total int64
	for _, it := range items {
		total += it.Amount
	}

	now := time.Now().UTC()
	snap := new(domain.WindowSnapshot{
		SnapshotID:      uuid.New(),
		TenantID:        tenantID,
		WindowID:        windowID,
		AccountID:       testSynthAccountID,
		MeterID:         w.MeterID,
		TotalAmount:     total,
		EventCount:      int64(len(items)),
		PayloadChecksum: checksum,
		ClosedAt:        now,
		ClosedBy:        testCloserActor,
		CreatedAt:       now,
	})

	w.Status = domain.WindowStateClosed
	w.ClosedAt = new(now)

	return []*domain.WindowSnapshot{snap}, nil
}

type mockLagChecker struct {
	err error
	lag int64
	mu  sync.Mutex
}

func (m *mockLagChecker) setLag(lag int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lag = lag
}

func (m *mockLagChecker) setErr(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.err = err
}

func (m *mockLagChecker) GetConsumerLag(_ context.Context) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lag, m.err
}

type retrySequenceRepo struct {
	err   error
	calls atomic.Int64
}

func (r *retrySequenceRepo) getCalls() int64 {
	return r.calls.Load()
}

func (r *retrySequenceRepo) GetExpiredOpenWindows(_ context.Context, _ time.Time) ([]*domain.BillingWindow, error) {
	return nil, nil
}

func (r *retrySequenceRepo) TransitionToClosing(_ context.Context, _ uuid.UUID, _ string) error {
	return nil
}

func (r *retrySequenceRepo) GetClosingWindows(_ context.Context, _ time.Time) ([]*domain.BillingWindow, error) {
	return nil, nil
}

func (r *retrySequenceRepo) CloseWindowSerializable(_ context.Context, tenantID uuid.UUID, windowID string) ([]*domain.WindowSnapshot, error) {
	if r.calls.Add(1) == 1 && r.err != nil {
		return nil, r.err
	}
	return []*domain.WindowSnapshot{
		{
			SnapshotID: uuid.New(),
			TenantID:   tenantID,
			WindowID:   windowID,
		},
	}, nil
}

func testConfig() Config {
	return Config{
		PollInterval:        testPollInterval,
		GracePeriod:         DefaultGracePeriod,
		MaxRetries:          testMaxRetries,
		BatchSize:           DefaultBatchSize,
		InitialRetryBackoff: testRetryBackoffInit,
		MaxRetryBackoff:     testRetryBackoffMax,
	}
}

func newTestDaemon(t testing.TB, cfg Config, repo Repository, lag LagChecker) *Daemon {
	t.Helper()
	d, err := NewDaemon(cfg, repo, lag, zap.NewNop())
	if err != nil {
		t.Fatalf("NewDaemon failed: %v", err)
	}
	return d
}

func addPendingWindow(repo *mockCloserRepo, windowID, meterID string, watermark time.Time) {
	endTime := watermark.Add(-DefaultGracePeriod)
	repo.addWindow(new(domain.BillingWindow{
		TenantID:      uuid.New(),
		WindowID:      windowID,
		MeterID:       meterID,
		StartTime:     endTime.Add(-time.Hour),
		EndTime:       endTime,
		WatermarkTime: watermark,
		Status:        domain.WindowStatePendingClose,
	}))
}
