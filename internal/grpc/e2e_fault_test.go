package grpcservice

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/domain"
)

func startE2ELoopbackServer(t *testing.T, handler *IngestHandler) (*Server, ingestv1.IngestServiceClient) {
	t.Helper()

	cfg := DefaultServerConfig()
	cfg.ListenAddr = "127.0.0.1:0"
	cfg.TLS = TLSConfig{InsecureDevPlaintext: true}
	cfg.Logger = zap.NewNop()

	srv, err := NewServerWithConfig(t.Context(), cfg.ListenAddr, handler, zap.NewNop(), cfg)
	if err != nil {
		t.Fatalf("NewServerWithConfig failed: %v", err)
	}

	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- srv.Serve()
	}()
	t.Cleanup(func() {
		srv.GracefulStop()
		if serveErr := <-serveErrCh; serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
			t.Errorf("gRPC server exited with unexpected error: %v", serveErr)
		}
	})

	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient failed: %v", err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})

	return srv, ingestv1.NewIngestServiceClient(conn)
}

func newE2EIngestRequest(tenantID uuid.UUID, accountID, idemKey string, delta int64) *ingestv1.IngestUsageRequest {
	return &ingestv1.IngestUsageRequest{
		TenantId:       tenantID.String(),
		AccountId:      accountID,
		MeterId:        "tokens",
		DeltaMicro:     delta,
		IdempotencyKey: idemKey,
		EventTime:      timestamppb.New(time.Now().UTC()),
	}
}

func TestE2E_ZeroDataLoss_HappyPathAndIdempotentReplay(t *testing.T) {
	t.Parallel()

	tenantID := uuid.NewV7()
	var remaining atomic.Int64
	remaining.Store(1000)

	adm := &fakeAdmission{
		admitFn: func(_ context.Context, _ uuid.UUID, _, _ string, delta int64) (*domain.AdmissionResult, error) {
			rem := remaining.Add(-delta)
			return &domain.AdmissionResult{
				Admitted:     true,
				Remaining:    rem,
				CurrentEpoch: 1,
			}, nil
		},
	}
	prod := &fakeProducer{}
	idem := newFakeIdempotencyCoordinator()
	handler := NewIngestHandler(adm, prod, &stubWindowReader{windowID: "win-1"}, idem, zap.NewNop())

	_, client := startE2ELoopbackServer(t, handler)
	req := newE2EIngestRequest(tenantID, "acc-happy", "idem-happy-1", 250)

	resp1, err := client.IngestUsage(t.Context(), req)
	if err != nil {
		t.Fatalf("first IngestUsage failed: %v", err)
	}
	if !resp1.GetAdmitted() || resp1.GetRemainingQuota() != 750 {
		t.Fatalf("unexpected first response: admitted=%v remaining=%d", resp1.GetAdmitted(), resp1.GetRemainingQuota())
	}

	resp2, err := client.IngestUsage(t.Context(), req)
	if err != nil {
		t.Fatalf("replay IngestUsage failed: %v", err)
	}
	if resp2.GetTransactionId() != resp1.GetTransactionId() || resp2.GetRemainingQuota() != 750 {
		t.Fatalf("unexpected replay response: tx1=%s tx2=%s remaining=%d", resp1.GetTransactionId(), resp2.GetTransactionId(), resp2.GetRemainingQuota())
	}
	if got := len(prod.events()); got != 1 {
		t.Fatalf("expected exactly 1 produced event after replay, got %d", got)
	}
}

func TestE2E_DownstreamFailureResilience_KafkaFailureRefundsQuota(t *testing.T) {
	t.Parallel()

	tenantID := uuid.NewV7()
	var remaining atomic.Int64
	remaining.Store(500)

	adm := &fakeAdmission{
		admitFn: func(_ context.Context, _ uuid.UUID, _, _ string, delta int64) (*domain.AdmissionResult, error) {
			rem := remaining.Add(-delta)
			return &domain.AdmissionResult{
				Admitted:     true,
				Remaining:    rem,
				CurrentEpoch: 1,
			}, nil
		},
		refundFn: func(ctx context.Context, _ uuid.UUID, _, _ string, delta int64, _ bool) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			remaining.Add(delta)
			return nil
		},
	}
	prod := &fakeProducer{
		produceFn: func(_ context.Context, _ *domain.UsageEvent) error {
			return errors.New("kafka broker unavailable")
		},
	}
	idem := newFakeIdempotencyCoordinator()
	handler := NewIngestHandler(adm, prod, &stubWindowReader{windowID: "win-1"}, idem, zap.NewNop())

	_, client := startE2ELoopbackServer(t, handler)
	_, err := client.IngestUsage(t.Context(), newE2EIngestRequest(tenantID, "acc-fail", "idem-kafka-fail", 120))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected codes.Unavailable on Kafka produce failure, got %v", err)
	}
	if adm.refundCalls.Load() != 1 {
		t.Fatalf("expected 1 compensating refund call, got %d", adm.refundCalls.Load())
	}
	if remaining.Load() != 500 {
		t.Fatalf("expected quota fully refunded to 500, got %d", remaining.Load())
	}
}

func TestE2E_StorageFailureHonesty_NeverAcksOrProduces(t *testing.T) {
	t.Parallel()

	tenantID := uuid.NewV7()
	adm := &fakeAdmission{
		admitFn: func(_ context.Context, _ uuid.UUID, _, _ string, _ int64) (*domain.AdmissionResult, error) {
			return nil, errors.New("postgres connection refused")
		},
	}
	prod := &fakeProducer{}
	idem := newFakeIdempotencyCoordinator()
	handler := NewIngestHandler(adm, prod, &stubWindowReader{windowID: "win-1"}, idem, zap.NewNop())

	_, client := startE2ELoopbackServer(t, handler)
	resp, err := client.IngestUsage(t.Context(), newE2EIngestRequest(tenantID, "acc-db-err", "idem-db-err", 50))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected codes.Unavailable on storage failure, got %v (resp=%v)", err, resp)
	}
	if got := len(prod.events()); got != 0 {
		t.Fatalf("expected 0 produced events when storage fails, got %d", got)
	}
}

func TestE2E_ConcurrentStorm_ZeroDuplicateAdmissions(t *testing.T) {
	t.Parallel()

	tenantID := uuid.NewV7()
	const workers = 24
	const uniqueKeys = 6
	const delta = 10

	var remaining atomic.Int64
	remaining.Store(1000)

	adm := &fakeAdmission{
		admitFn: func(_ context.Context, _ uuid.UUID, _, _ string, d int64) (*domain.AdmissionResult, error) {
			rem := remaining.Add(-d)
			return &domain.AdmissionResult{
				Admitted:     true,
				Remaining:    rem,
				CurrentEpoch: 1,
			}, nil
		},
	}
	prod := &fakeProducer{}
	idem := newFakeIdempotencyCoordinator()
	handler := NewIngestHandler(adm, prod, &stubWindowReader{windowID: "win-1"}, idem, zap.NewNop())

	_, client := startE2ELoopbackServer(t, handler)

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := range workers {
		wg.Go(func() {
			key := fmt.Sprintf("storm-key-%d", i%uniqueKeys)
			resp, err := client.IngestUsage(t.Context(), newE2EIngestRequest(tenantID, "acc-storm", key, delta))
			if err != nil {
				errCh <- fmt.Errorf("worker %d: %w", i, err)
				return
			}
			if !resp.GetAdmitted() {
				errCh <- fmt.Errorf("worker %d: expected admitted=true", i)
			}
		})
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatal(err)
	}

	if got := len(prod.events()); got != uniqueKeys {
		t.Fatalf("expected exactly %d produced events across storm, got %d", uniqueKeys, got)
	}
	wantRemaining := int64(1000 - uniqueKeys*delta)
	if got := remaining.Load(); got != wantRemaining {
		t.Fatalf("expected remaining=%d, got %d", wantRemaining, got)
	}
}

func TestE2E_MidFlightGracefulShutdownDrain(t *testing.T) {
	t.Parallel()

	tenantID := uuid.NewV7()
	inProduce := make(chan struct{})
	releaseProduce := make(chan struct{})

	adm := &fakeAdmission{}
	prod := &fakeProducer{
		produceFn: func(ctx context.Context, ev *domain.UsageEvent) error {
			close(inProduce)
			select {
			case <-releaseProduce:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	idem := newFakeIdempotencyCoordinator()
	handler := NewIngestHandler(adm, prod, &stubWindowReader{windowID: "win-1"}, idem, zap.NewNop())

	srv, client := startE2ELoopbackServer(t, handler)

	rpcDone := make(chan error, 1)
	go func() {
		_, err := client.IngestUsage(t.Context(), newE2EIngestRequest(tenantID, "acc-drain", "idem-drain-1", 25))
		rpcDone <- err
	}()

	<-inProduce

	drainDone := make(chan error, 1)
	go func() {
		srv.GracefulStop()
		drainCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		drainDone <- handler.Drain(drainCtx)
	}()

	// Verify Drain does not finish before the in-flight RPC completes.
	select {
	case err := <-drainDone:
		t.Fatalf("drain completed prematurely while RPC was in flight: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseProduce)

	if err := <-rpcDone; err != nil {
		t.Fatalf("in-flight RPC failed during graceful drain: %v", err)
	}
	if err := <-drainDone; err != nil {
		t.Fatalf("handler.Drain failed: %v", err)
	}
}

func TestE2E_HandlerPanicIsolation_UnaryAndStream(t *testing.T) {
	t.Parallel()

	tenantID := uuid.NewV7()
	var shouldPanic atomic.Bool
	shouldPanic.Store(true)

	adm := &fakeAdmission{
		admitFn: func(_ context.Context, _ uuid.UUID, _, _ string, _ int64) (*domain.AdmissionResult, error) {
			if shouldPanic.Load() {
				panic("simulated admission panic")
			}
			return &domain.AdmissionResult{
				Admitted:     true,
				Remaining:    900,
				CurrentEpoch: 1,
			}, nil
		},
	}
	prod := &fakeProducer{}
	idem := newFakeIdempotencyCoordinator()
	handler := NewIngestHandler(adm, prod, &stubWindowReader{windowID: "win-1"}, idem, zap.NewNop())

	_, client := startE2ELoopbackServer(t, handler)

	// Unary panic must be isolated to codes.Internal.
	_, unaryErr := client.IngestUsage(t.Context(), newE2EIngestRequest(tenantID, "acc-panic", "idem-panic-unary", 10))
	if status.Code(unaryErr) != codes.Internal {
		t.Fatalf("expected codes.Internal on unary panic, got %v", unaryErr)
	}

	// Stream panic must be isolated to codes.Internal.
	stream, err := client.IngestStream(t.Context())
	if err != nil {
		t.Fatalf("IngestStream open failed: %v", err)
	}
	if sendErr := stream.Send(&ingestv1.IngestStreamRequest{
		TenantId:       tenantID.String(),
		AccountId:      "acc-panic",
		MeterId:        "tokens",
		DeltaMicro:     10,
		IdempotencyKey: "idem-panic-stream",
		EventTime:      timestamppb.New(time.Now().UTC()),
	}); sendErr != nil {
		t.Fatalf("stream.Send failed: %v", sendErr)
	}
	_, streamErr := stream.CloseAndRecv()
	if status.Code(streamErr) != codes.Internal {
		t.Fatalf("expected codes.Internal on stream panic, got %v", streamErr)
	}

	// Server must remain healthy for subsequent requests after panics.
	shouldPanic.Store(false)
	resp, okErr := client.IngestUsage(t.Context(), newE2EIngestRequest(tenantID, "acc-panic", "idem-post-panic", 10))
	if okErr != nil {
		t.Fatalf("post-panic IngestUsage failed: %v", okErr)
	}
	if !resp.GetAdmitted() {
		t.Fatalf("expected post-panic request to be admitted")
	}
}
