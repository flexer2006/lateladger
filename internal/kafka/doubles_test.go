package kafka

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
)

const (
	synthTraceParentHex    = "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01"
	synthTraceIDHex        = "0102030405060708090a0b0c0d0e0f10"
	synthSpanIDHex         = "0102030405060708"
	synthAccountID         = "acct-synth-001"
	synthMeterID           = "meter-synth-001"
	synthWindowActiveID    = "win-synth-active-001"
	synthWindowEffectiveID = "win-synth-effective-002"
	synthWindowBenchID     = "win-synth-bench-001"
	synthGroupID           = "group-synth-001"
	synthTopicName         = "topic-synth-001"
	synthCommandTagExec    = "EXEC 1"
)

var (
	synthEpoch = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

	staticStubTag     = pgconn.NewCommandTag(synthCommandTagExec)
	staticBenchRow    = new(stubRow{token: 1, lastOffset: -1, hasStatic: true})
	benchOpenWindow   = new(domain.BillingWindow{WindowID: synthWindowBenchID, MeterID: synthMeterID, Status: domain.WindowStateOpen})
	benchEffectiveWin = new(domain.BillingWindow{WindowID: synthWindowEffectiveID, MeterID: synthMeterID, Status: domain.WindowStateOpen})
)

type stubRow struct {
	scanFunc          func(dest ...any) error
	token, lastOffset int64
	hasStatic         bool
}

var _ pgx.Row = (*stubRow)(nil)

func (r *stubRow) Scan(dest ...any) error {
	if r.scanFunc != nil {
		return r.scanFunc(dest...)
	}
	if r.hasStatic {
		if len(dest) > 0 {
			if p0, ok := dest[0].(*int64); ok {
				*p0 = r.token
			}
		}
		if len(dest) > 1 {
			if p1, ok := dest[1].(*int64); ok {
				*p1 = r.lastOffset
			}
		}
		return nil
	}
	return pgx.ErrNoRows
}

type stubTx struct {
	defaultRow               pgx.Row
	queryRowFunc             func(query string, args ...any) pgx.Row
	execFunc                 func(query string, args ...any) (pgconn.CommandTag, error)
	commitFunc, rollbackFunc func() error
}

var _ pgx.Tx = (*stubTx)(nil)

func (s *stubTx) Begin(context.Context) (pgx.Tx, error) { return s, nil }

func (s *stubTx) Commit(context.Context) error {
	if s.commitFunc != nil {
		return s.commitFunc()
	}
	return nil
}

func (s *stubTx) Rollback(context.Context) error {
	if s.rollbackFunc != nil {
		return s.rollbackFunc()
	}
	return nil
}

func (*stubTx) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, nil
}

func (*stubTx) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults { return nil }

func (*stubTx) LargeObjects() pgx.LargeObjects { return pgx.LargeObjects{} }

func (*stubTx) Prepare(context.Context, string, string) (*pgconn.StatementDescription, error) {
	return nil, nil
}

func (s *stubTx) Exec(_ context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	if s.execFunc != nil {
		return s.execFunc(sql, arguments...)
	}
	return staticStubTag, nil
}

func (*stubTx) Query(context.Context, string, ...any) (pgx.Rows, error) { return nil, nil }

func (s *stubTx) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	if s.queryRowFunc != nil {
		return s.queryRowFunc(sql, args...)
	}
	if s.defaultRow != nil {
		return s.defaultRow
	}
	return new(stubRow)
}

func (*stubTx) Conn() *pgx.Conn { return nil }

type fakeTxState struct {
	execCalls []string
	mu        sync.Mutex
	committed bool
}

func (s *fakeTxState) isCommitted() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.committed
}

func (s *fakeTxState) execs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.execCalls)
}

func newFakeTx(t *testing.T, token, lastOffset int64, onCommit func() error) (*stubTx, *fakeTxState) {
	t.Helper()
	state := new(fakeTxState)
	row := new(stubRow{token: token, lastOffset: lastOffset, hasStatic: true})
	tx := new(stubTx{
		defaultRow: row,
		execFunc: func(query string, _ ...any) (pgconn.CommandTag, error) {
			state.mu.Lock()
			state.execCalls = append(state.execCalls, query)
			state.mu.Unlock()
			return staticStubTag, nil
		},
		commitFunc: func() error {
			if onCommit != nil {
				if err := onCommit(); err != nil {
					return err
				}
			}
			state.mu.Lock()
			state.committed = true
			state.mu.Unlock()
			return nil
		},
	})
	return tx, state
}

type fakeInboxRepo struct {
	seenIdempotency                 map[string]bool
	committedReservations           map[string]bool
	settledReservations             map[string]bool
	windowsByID                     map[string]*domain.BillingWindow
	metersByID                      map[string]*domain.Meter
	resolvedWindow, effectiveWindow *domain.BillingWindow
	provisionedWindows              []*domain.BillingWindow
	recordedEvents                  []*domain.UsageEvent
	recordedTraceIDs                []string
	boundTraceparents               []string
	lateAdjustments                 []*domain.LateAdjustment
	updatedInboxes                  []*domain.KafkaConsumerInbox
	totalConsumed                   int64
	quotaIncrements                 int
	mu                              sync.Mutex
	resolveNotFound                 bool
}

var _ InboxStore = (*fakeInboxRepo)(nil)

func (*fakeInboxRepo) Pool() *pgxpool.Pool { return nil }

func (f *fakeInboxRepo) InsertUsageEvent(ctx context.Context, _ pgx.Tx, event *domain.UsageEvent) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.seenIdempotency == nil {
		f.seenIdempotency = make(map[string]bool)
	}
	key := fmt.Sprintf("%s:%s:%s", event.TenantID, event.AccountID, event.IdempotencyKey)
	if f.seenIdempotency[key] {
		return false, nil
	}
	f.seenIdempotency[key] = true
	f.recordedEvents = append(f.recordedEvents, new(*event))
	sc := trace.SpanFromContext(ctx).SpanContext()
	f.recordedTraceIDs = append(f.recordedTraceIDs, sc.TraceID().String())
	return true, nil
}

func (f *fakeInboxRepo) IncrementQuotaConsumed(_ context.Context, _ pgx.Tx, _ uuid.UUID, _, _ string, amount int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.quotaIncrements++
	f.totalConsumed += amount
	return nil
}

func (f *fakeInboxRepo) UpdateConsumerInbox(_ context.Context, _ pgx.Tx, inbox *domain.KafkaConsumerInbox) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updatedInboxes = append(f.updatedInboxes, new(*inbox))
	return nil
}

func (f *fakeInboxRepo) GetWindowByIDTx(_ context.Context, _ pgx.Tx, _ uuid.UUID, windowID string) (*domain.BillingWindow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.windowsByID != nil {
		if w, ok := f.windowsByID[windowID]; ok {
			return w, nil
		}
	}
	return nil, postgres.ErrNotFound
}

func (f *fakeInboxRepo) ResolveWindowForEventTx(_ context.Context, _ pgx.Tx, _ uuid.UUID, meterID string, _ time.Time) (*domain.BillingWindow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.resolveNotFound {
		return nil, postgres.ErrNotFound
	}
	if f.resolvedWindow != nil {
		return f.resolvedWindow, nil
	}
	return new(domain.BillingWindow{
		WindowID: synthWindowActiveID,
		MeterID:  meterID,
		Status:   domain.WindowStateOpen,
	}), nil
}

func (f *fakeInboxRepo) EnsureEffectiveOpenWindowTx(_ context.Context, _ pgx.Tx, closedWin *domain.BillingWindow, _ time.Time) (*domain.BillingWindow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.effectiveWindow != nil {
		return f.effectiveWindow, nil
	}
	return new(domain.BillingWindow{
		WindowID: synthWindowEffectiveID,
		MeterID:  closedWin.MeterID,
		Status:   domain.WindowStateOpen,
	}), nil
}

func (f *fakeInboxRepo) RecordLateAdjustment(_ context.Context, _ pgx.Tx, adj *domain.LateAdjustment) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lateAdjustments = append(f.lateAdjustments, new(*adj))
	return nil
}

func (f *fakeInboxRepo) recorded() []*domain.UsageEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.recordedEvents)
}

func (f *fakeInboxRepo) adjustments() []*domain.LateAdjustment {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.lateAdjustments)
}

func (f *fakeInboxRepo) inboxes() []*domain.KafkaConsumerInbox {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.updatedInboxes)
}

func (f *fakeInboxRepo) quotaStats() (increments int, totalConsumed int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.quotaIncrements, f.totalConsumed
}

func (f *fakeInboxRepo) GetWindowByIDForShareTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, windowID string) (*domain.BillingWindow, error) {
	return f.GetWindowByIDTx(ctx, tx, tenantID, windowID)
}

func (f *fakeInboxRepo) BindTxSessionContext(_ context.Context, _ pgx.Tx, _ uuid.UUID, traceparent string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if traceparent != "" {
		f.boundTraceparents = append(f.boundTraceparents, traceparent)
	}
	return nil
}

func (f *fakeInboxRepo) GetMeterTx(_ context.Context, _ pgx.Tx, _ uuid.UUID, meterID string) (*domain.Meter, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.metersByID != nil {
		if m, ok := f.metersByID[meterID]; ok {
			return m, nil
		}
	}
	return nil, postgres.ErrNotFound
}

func (f *fakeInboxRepo) EnsureOpenWindowTx(
	_ context.Context,
	_ pgx.Tx,
	tenantID uuid.UUID,
	meterID string,
	startTime, endTime, watermarkTime time.Time,
	gracePeriodSec int32,
) (*domain.BillingWindow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	winID := domain.CanonicalWindowID(meterID, startTime)
	if f.windowsByID == nil {
		f.windowsByID = make(map[string]*domain.BillingWindow)
	}
	if existing, ok := f.windowsByID[winID]; ok {
		return existing, nil
	}
	w := new(domain.BillingWindow{
		TenantID:           tenantID,
		WindowID:           winID,
		MeterID:            meterID,
		StartTime:          startTime,
		EndTime:            endTime,
		WatermarkTime:      watermarkTime,
		GracePeriodSeconds: gracePeriodSec,
		Status:             domain.WindowStateOpen,
	})
	f.windowsByID[winID] = w
	f.provisionedWindows = append(f.provisionedWindows, w)
	return w, nil
}

func (f *fakeInboxRepo) SettleCommittedReservationTx(
	_ context.Context,
	_ pgx.Tx,
	tenantID uuid.UUID,
	accountID, idempotencyKey string,
) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s:%s:%s", tenantID, accountID, idempotencyKey)
	if f.committedReservations != nil && f.committedReservations[key] {
		delete(f.committedReservations, key)
		if f.settledReservations == nil {
			f.settledReservations = make(map[string]bool)
		}
		f.settledReservations[key] = true
		return true, nil
	}
	return false, nil
}

type benchInboxRepo struct{}

var _ InboxStore = (*benchInboxRepo)(nil)

func (*benchInboxRepo) Pool() *pgxpool.Pool { return nil }

func (*benchInboxRepo) InsertUsageEvent(context.Context, pgx.Tx, *domain.UsageEvent) (bool, error) {
	return true, nil
}

func (*benchInboxRepo) IncrementQuotaConsumed(context.Context, pgx.Tx, uuid.UUID, string, string, int64) error {
	return nil
}

func (*benchInboxRepo) UpdateConsumerInbox(context.Context, pgx.Tx, *domain.KafkaConsumerInbox) error {
	return nil
}

func (*benchInboxRepo) GetWindowByIDTx(context.Context, pgx.Tx, uuid.UUID, string) (*domain.BillingWindow, error) {
	return benchOpenWindow, nil
}

func (*benchInboxRepo) ResolveWindowForEventTx(context.Context, pgx.Tx, uuid.UUID, string, time.Time) (*domain.BillingWindow, error) {
	return benchOpenWindow, nil
}

func (*benchInboxRepo) EnsureEffectiveOpenWindowTx(context.Context, pgx.Tx, *domain.BillingWindow, time.Time) (*domain.BillingWindow, error) {
	return benchEffectiveWin, nil
}

func (*benchInboxRepo) RecordLateAdjustment(context.Context, pgx.Tx, *domain.LateAdjustment) error {
	return nil
}

type fakeConsumerSnapshot struct {
	committedRecords []*kgo.Record
	commitCtxErrs    []error
	rewindOffsets    []map[int32]int64
	allowRebalCalls  int
	closed           bool
}

type fakeConsumerClient struct {
	onPoll                     func(call int) kgo.Fetches
	onSetOffsets               func(map[string]map[int32]kgo.EpochOffset)
	committedRecords           []*kgo.Record
	commitCtxErrs              []error
	rewindOffsets              []map[int32]int64
	pollCalls, allowRebalCalls int
	mu                         sync.Mutex
	closed                     bool
}

var _ consumerClient = (*fakeConsumerClient)(nil)

func (f *fakeConsumerClient) PollRecords(ctx context.Context, _ int) kgo.Fetches {
	f.mu.Lock()
	f.pollCalls++
	call := f.pollCalls
	fn := f.onPoll
	f.mu.Unlock()

	if fn != nil {
		return fn(call)
	}
	<-ctx.Done()
	return nil
}

func (f *fakeConsumerClient) CommitRecords(ctx context.Context, rs ...*kgo.Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commitCtxErrs = append(f.commitCtxErrs, ctx.Err())
	f.committedRecords = append(f.committedRecords, rs...)
	return ctx.Err()
}

func (f *fakeConsumerClient) SetOffsets(setOffsets map[string]map[int32]kgo.EpochOffset) {
	f.mu.Lock()
	copied := make(map[int32]int64)
	for _, parts := range setOffsets {
		for p, eo := range parts {
			copied[p] = eo.Offset
		}
	}
	f.rewindOffsets = append(f.rewindOffsets, copied)
	fn := f.onSetOffsets
	f.mu.Unlock()

	if fn != nil {
		fn(setOffsets)
	}
}

func (f *fakeConsumerClient) AllowRebalance() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.allowRebalCalls++
}

func (f *fakeConsumerClient) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
}

func (f *fakeConsumerClient) snapshot() fakeConsumerSnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	return fakeConsumerSnapshot{
		committedRecords: slices.Clone(f.committedRecords),
		commitCtxErrs:    slices.Clone(f.commitCtxErrs),
		rewindOffsets:    slices.Clone(f.rewindOffsets),
		allowRebalCalls:  f.allowRebalCalls,
		closed:           f.closed,
	}
}

type fakeDLQRecord struct {
	cause error
	rec   *kgo.Record
}

type fakeDLQProducer struct {
	err     error
	records []fakeDLQRecord
	mu      sync.Mutex
	closed  bool
}

var _ DLQProducer = (*fakeDLQProducer)(nil)

func (d *fakeDLQProducer) ProduceDLQ(_ context.Context, rec *kgo.Record, cause error) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err != nil {
		return d.err
	}
	d.records = append(d.records, fakeDLQRecord{rec: rec, cause: cause})
	return nil
}

func (d *fakeDLQProducer) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	return nil
}

func (d *fakeDLQProducer) snapshot() []fakeDLQRecord {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.records)
}

func (c *FranzConsumer) setDLQProducer(dlq DLQProducer) {
	c.dlq = dlq
	c.ownsDLQ = false
}

func (p *BatchProcessor) setTxBeginner(fn func(ctx context.Context) (pgx.Tx, error)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.beginTxFunc = fn
}

func (r *ReplayRunner) setTxBeginner(fn func(ctx context.Context) (pgx.Tx, error)) {
	r.beginTxFunc = fn
}
