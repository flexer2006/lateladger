package grpcservice

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/domain"
)

const (
	synthAccountID    = "acct-synth-001"
	synthMeterID      = "meter-synth-001"
	synthWindowID     = "win-synth-active-001"
	defaultMockRemain = int64(1000000)
)

var synthEpoch = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

type noopAdmitter struct{}

var _ QuotaAdmitter = noopAdmitter{}

func (noopAdmitter) AdmitEvent(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error) {
	return new(domain.AdmissionResult{
		Admitted:     true,
		Remaining:    defaultMockRemain,
		CurrentEpoch: 1,
	}), nil
}

func (noopAdmitter) RefundQuota(context.Context, uuid.UUID, string, string, int64, bool) error {
	return nil
}

type noopProducer struct{}

var _ UsageEventProducer = noopProducer{}

func (noopProducer) ProduceUsageEvent(context.Context, *domain.UsageEvent) error {
	return nil
}

type fakeAdmission struct {
	admitFn     func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error)
	refundFn    func(context.Context, uuid.UUID, string, string, int64, bool) error
	refundCalls atomic.Int64
	mu          sync.Mutex
}

var _ QuotaAdmitter = (*fakeAdmission)(nil)

func (f *fakeAdmission) AdmitEvent(ctx context.Context, tenantID uuid.UUID, accountID, meterID string, deltaMicro int64) (*domain.AdmissionResult, error) {
	f.mu.Lock()
	fn := f.admitFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, tenantID, accountID, meterID, deltaMicro)
	}
	return new(domain.AdmissionResult{
		Admitted:     true,
		Remaining:    defaultMockRemain,
		CurrentEpoch: 1,
	}), nil
}

func (f *fakeAdmission) RefundQuota(ctx context.Context, tenantID uuid.UUID, accountID, meterID string, deltaMicro int64, degraded bool) error {
	f.refundCalls.Add(1)
	f.mu.Lock()
	fn := f.refundFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, tenantID, accountID, meterID, deltaMicro, degraded)
	}
	return nil
}

type fakeProducer struct {
	produceFn      func(context.Context, *domain.UsageEvent) error
	producedEvents []*domain.UsageEvent
	mu             sync.Mutex
}

var _ UsageEventProducer = (*fakeProducer)(nil)

func (f *fakeProducer) ProduceUsageEvent(ctx context.Context, event *domain.UsageEvent) error {
	f.mu.Lock()
	fn := f.produceFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, event)
	}
	f.mu.Lock()
	f.producedEvents = append(f.producedEvents, event)
	f.mu.Unlock()
	return nil
}

func (f *fakeProducer) events() []*domain.UsageEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.producedEvents)
}

type fakeIngestStream struct {
	recvErr  error
	ctxFn    func() context.Context
	response *ingestv1.IngestStreamResponse
	requests []*ingestv1.IngestStreamRequest
	index    int
}

var _ ingestv1.IngestService_IngestStreamServer = (*fakeIngestStream)(nil)

func newFakeIngestStream(t *testing.T, requests []*ingestv1.IngestStreamRequest, recvErr error) *fakeIngestStream {
	t.Helper()
	return new(fakeIngestStream{
		ctxFn:    t.Context,
		requests: requests,
		recvErr:  recvErr,
	})
}

func (s *fakeIngestStream) SendAndClose(resp *ingestv1.IngestStreamResponse) error {
	s.response = resp
	return nil
}

func (s *fakeIngestStream) Recv() (*ingestv1.IngestStreamRequest, error) {
	if s.index >= len(s.requests) {
		if s.recvErr != nil {
			return nil, s.recvErr
		}
		return nil, io.EOF
	}
	req := s.requests[s.index]
	s.index++
	return req, nil
}

func (*fakeIngestStream) SetHeader(metadata.MD) error  { return nil }
func (*fakeIngestStream) SendHeader(metadata.MD) error { return nil }
func (*fakeIngestStream) SetTrailer(metadata.MD)       {}
func (s *fakeIngestStream) Context() context.Context   { return s.ctxFn() }
func (*fakeIngestStream) SendMsg(any) error            { return nil }
func (*fakeIngestStream) RecvMsg(any) error            { return nil }

type stubWindowReader struct {
	replayRes    *domain.AdmissionResult
	replayErr    error
	windowID     string
	windowStatus domain.WindowState
}

var (
	_ ActiveWindowReader      = (*stubWindowReader)(nil)
	_ IdempotencyReplayLookup = (*stubWindowReader)(nil)
)

func (r *stubWindowReader) GetActiveWindow(context.Context, uuid.UUID, string, time.Time) (*domain.BillingWindow, error) {
	return new(domain.BillingWindow{
		WindowID: r.windowID,
		Status:   r.windowStatus,
	}), nil
}

func (r *stubWindowReader) LookupIdempotencyReplay(context.Context, uuid.UUID, string, string, string) (*domain.AdmissionResult, error) {
	return r.replayRes, r.replayErr
}

type fakeIdempotencyKey struct {
	idemKey  string
	tenantID uuid.UUID
}

type fakeIdempotencyCoordinator struct {
	claimErr, finalizeErr, releaseErr, durableErr error
	durableReplay                                 *domain.AdmissionResult
	records                                       map[fakeIdempotencyKey]IdempotencyRecord
	mu                                            sync.Mutex
	claimCalls, finalizeCalls, releaseCalls       atomic.Int64
}

var _ IdempotencyCoordinator = (*fakeIdempotencyCoordinator)(nil)

func newFakeIdempotencyCoordinator() *fakeIdempotencyCoordinator {
	return new(fakeIdempotencyCoordinator{
		records: make(map[fakeIdempotencyKey]IdempotencyRecord),
	})
}

func (f *fakeIdempotencyCoordinator) ClaimIdempotency(
	_ context.Context,
	tenantID uuid.UUID,
	_, _, idempotencyKey, fingerprint string,
	_ time.Duration,
) (*IdempotencyClaim, error) {
	f.claimCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.claimErr != nil {
		return nil, f.claimErr
	}
	k := fakeIdempotencyKey{tenantID: tenantID, idemKey: idempotencyKey}
	if rec, exists := f.records[k]; exists {
		if rec.Fingerprint != "" && rec.Fingerprint != fingerprint {
			return new(IdempotencyClaim{Status: IdempotencyConflict, Record: rec}), nil
		}
		if rec.State == idempotencyStateFinalized {
			return new(IdempotencyClaim{Status: IdempotencyFinalized, Record: rec}), nil
		}
		return new(IdempotencyClaim{Status: IdempotencyInProgress, Record: rec}), nil
	}
	nonce := uuid.NewV7().String()
	rec := IdempotencyRecord{
		State:       "IN_PROGRESS",
		Fingerprint: fingerprint,
		Nonce:       nonce,
	}
	f.records[k] = rec
	return new(IdempotencyClaim{Status: IdempotencyClaimed, Record: rec}), nil
}

func (f *fakeIdempotencyCoordinator) FinalizeIdempotency(
	_ context.Context,
	tenantID uuid.UUID,
	idempotencyKey, nonce string,
	rec IdempotencyRecord,
	_ time.Duration,
) error {
	f.finalizeCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.finalizeErr != nil {
		return f.finalizeErr
	}
	k := fakeIdempotencyKey{tenantID: tenantID, idemKey: idempotencyKey}
	if cur, ok := f.records[k]; ok && cur.Nonce != "" && nonce != "" && cur.Nonce != nonce {
		return nil
	}
	rec.State = idempotencyStateFinalized
	f.records[k] = rec
	return nil
}

func (f *fakeIdempotencyCoordinator) ReleaseIdempotency(
	_ context.Context,
	tenantID uuid.UUID,
	idempotencyKey, nonce string,
) error {
	f.releaseCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.releaseErr != nil {
		return f.releaseErr
	}
	k := fakeIdempotencyKey{tenantID: tenantID, idemKey: idempotencyKey}
	if cur, ok := f.records[k]; ok && (nonce == "" || cur.Nonce == nonce) {
		delete(f.records, k)
	}
	return nil
}

func (f *fakeIdempotencyCoordinator) LookupDurableReplay(
	_ context.Context,
	_ uuid.UUID,
	_, _, _, _ string,
) (*domain.AdmissionResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.durableReplay, f.durableErr
}

type fakeWindowCloser struct {
	closeErr, sealErr error
	seal              *domain.WindowSeal
	snaps             []*domain.WindowSnapshot
}

var _ WindowCloser = (*fakeWindowCloser)(nil)

func (f *fakeWindowCloser) CloseWindow(context.Context, uuid.UUID, string) ([]*domain.WindowSnapshot, error) {
	if f.closeErr != nil {
		return nil, f.closeErr
	}
	return f.snaps, nil
}

func (f *fakeWindowCloser) GetWindowSeal(context.Context, uuid.UUID, string) (*domain.WindowSeal, error) {
	if f.sealErr != nil {
		return nil, f.sealErr
	}
	return f.seal, nil
}

type fakeQuotaTopUpper struct {
	err   error
	bal   *domain.QuotaBalance
	epoch int64
	calls atomic.Int64
}

var _ QuotaTopUpper = (*fakeQuotaTopUpper)(nil)

func (f *fakeQuotaTopUpper) TopUpQuota(_ context.Context, tenantID uuid.UUID, accountID, meterID string, deltaMicro int64) (*domain.QuotaBalance, int64, error) {
	f.calls.Add(1)
	if f.err != nil {
		return nil, 0, f.err
	}
	if f.bal != nil {
		return f.bal, f.epoch, nil
	}
	return new(domain.QuotaBalance{
		TenantID:         tenantID,
		AccountID:        accountID,
		MeterID:          meterID,
		AllocatedAmount:  1000 + deltaMicro,
		RemainingAmount:  1000 + deltaMicro,
		Version:          2,
		LastReconciledAt: synthEpoch,
	}), max(int64(1), f.epoch), nil
}

type fakeBalanceReader struct {
	err  error
	view *AccountBalanceView
}

var _ BalanceReader = (*fakeBalanceReader)(nil)

func (f *fakeBalanceReader) GetAccountBalance(context.Context, uuid.UUID, string, string) (*AccountBalanceView, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.view, nil
}

func dialTestTLSConn(t *testing.T, addr string, tlsCfg *tls.Config, timeout time.Duration) (*grpc.ClientConn, context.Context) {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	t.Cleanup(cancel)
	return conn, ctx
}

func dialTestTLS13Conn(t *testing.T, addr string, caPool *x509.CertPool, timeout time.Duration, certs ...tls.Certificate) (*grpc.ClientConn, context.Context) {
	t.Helper()
	return dialTestTLSConn(t, addr, &tls.Config{
		RootCAs:      caPool,
		MinVersion:   tls.VersionTLS13,
		Certificates: certs,
	}, timeout)
}
