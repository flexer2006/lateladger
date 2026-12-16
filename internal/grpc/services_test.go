package grpcservice

import (
	"context"
	"testing"
	"time"
	"uuid"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/domain"
)

func TestFARC002_CloserQuotaQueryServices_EndToEnd(t *testing.T) {
	t.Parallel()

	tenantA := uuid.NewV7()
	tenantB := uuid.NewV7()
	pki := generateTestPKI(t, tenantA)
	tok := "tok-svc-tenant-a"
	auth := NewStaticTokenAuthenticator(map[string]uuid.UUID{tok: tenantA})

	snapID := uuid.NewV7()
	closerStub := new(fakeWindowCloser{
		snaps: []*domain.WindowSnapshot{
			{
				SnapshotID:      snapID,
				TenantID:        tenantA,
				WindowID:        "win-synth-001",
				AccountID:       synthAccountID,
				MeterID:         synthMeterID,
				TotalAmount:     5000,
				EventCount:      12,
				PayloadChecksum: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
				ClosedAt:        synthEpoch,
			},
		},
	})
	topUpper := new(fakeQuotaTopUpper{epoch: 4})
	idem := newFakeIdempotencyCoordinator()
	balReader := new(fakeBalanceReader{
		view: new(AccountBalanceView{
			AccountID:       synthAccountID,
			MeterID:         synthMeterID,
			ActiveWindowID:  "win-synth-active-001",
			Source:          ingestv1.BalanceSource_BALANCE_SOURCE_REDIS_HOT_CACHE,
			AllocatedAmount: 2000,
			ConsumedAmount:  500,
			RemainingAmount: 1500,
			AdmissionEpoch:  4,
			Version:         3,
		}),
	})

	ingestHandler := NewIngestHandler(new(fakeAdmission), new(fakeProducer), nil, idem, nil)
	closerHandler := NewCloserHandler(closerStub)
	quotaHandler := NewQuotaHandler(topUpper, idem)
	queryHandler := NewQueryHandler(balReader)

	srv := startTestServer(t, ingestHandler, ServerConfig{
		Authenticator: auth,
		Closer:        closerHandler,
		Quota:         quotaHandler,
		Query:         queryHandler,
		TLS: TLSConfig{
			CertFile: pki.serverCertFile,
			KeyFile:  pki.serverKeyFile,
		},
	})

	conn, ctx := dialTestTLS13Conn(t, srv.Addr(), pki.caPool, 5*time.Second)
	authCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs("x-api-key", tok))

	closerClient := ingestv1.NewCloserServiceClient(conn)
	closeResp, err := closerClient.CloseWindow(authCtx, new(ingestv1.CloseWindowRequest{
		TenantId: tenantA.String(),
		WindowId: "win-synth-001",
	}))
	if err != nil {
		t.Fatalf("CloseWindow failed: %v", err)
	}
	if closeResp.GetStatus() != string(domain.WindowStateClosed) || closeResp.GetTotalAmount() != 5000 || closeResp.GetEventCount() != 12 || len(closeResp.GetSnapshots()) != 1 {
		t.Fatalf("unexpected CloseWindowResponse: %+v", closeResp)
	}

	if _, cErr := closerClient.CloseWindow(authCtx, new(ingestv1.CloseWindowRequest{
		TenantId: tenantB.String(),
		WindowId: "win-synth-001",
	})); status.Code(cErr) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied on cross-tenant CloseWindow, got %v", cErr)
	}

	quotaClient := ingestv1.NewQuotaServiceClient(conn)
	topReq := new(ingestv1.TopUpQuotaRequest{
		TenantId:       tenantA.String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		AmountDelta:    500,
		Reason:         "manual-topup",
		IdempotencyKey: "idem-topup-001",
	})
	topResp1, err := quotaClient.TopUpQuota(authCtx, topReq)
	if err != nil || topResp1.GetRemainingAmount() != 1500 || topResp1.GetAdmissionEpoch() != 4 {
		t.Fatalf("TopUpQuota failed: resp=%+v err=%v", topResp1, err)
	}
	topResp2, err := quotaClient.TopUpQuota(authCtx, topReq)
	if err != nil || topResp2.GetRemainingAmount() != 1500 {
		t.Fatalf("TopUpQuota idempotent replay failed: resp=%+v err=%v", topResp2, err)
	}
	if topResp2.GetAllocatedAmount() != topResp1.GetAllocatedAmount() || topResp2.GetConsumedAmount() != topResp1.GetConsumedAmount() || topResp2.GetVersion() != topResp1.GetVersion() {
		t.Fatalf("TopUpQuota replay dropped balance metadata: got %+v, want %+v", topResp2, topResp1)
	}
	if idem.records[fakeIdempotencyKey{tenantID: tenantA, idemKey: "idem-topup-001"}].EventID == "" {
		t.Fatal("expected non-empty EventID stored in TopUpQuota FinalizeIdempotency record")
	}
	if calls := topUpper.calls.Load(); calls != 1 {
		t.Fatalf("expected 1 TopUpQuota backend call across idempotent replay, got %d", calls)
	}

	topConflict := new(ingestv1.TopUpQuotaRequest{
		TenantId:       tenantA.String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		AmountDelta:    999,
		Reason:         "manual-topup",
		IdempotencyKey: "idem-topup-001",
	})
	if _, qErr := quotaClient.TopUpQuota(authCtx, topConflict); status.Code(qErr) != codes.AlreadyExists {
		t.Fatalf("expected AlreadyExists on conflicting TopUpQuota idempotency_key, got %v", qErr)
	}

	queryClient := ingestv1.NewQueryServiceClient(conn)
	balResp, err := queryClient.GetAccountBalance(authCtx, new(ingestv1.GetAccountBalanceRequest{
		TenantId:  tenantA.String(),
		AccountId: synthAccountID,
		MeterId:   synthMeterID,
	}))
	if err != nil {
		t.Fatalf("GetAccountBalance failed: %v", err)
	}
	if balResp.GetRemainingAmount() != 1500 || balResp.GetSource() != ingestv1.BalanceSource_BALANCE_SOURCE_REDIS_HOT_CACHE || balResp.GetActiveWindowId() != "win-synth-active-001" {
		t.Fatalf("unexpected GetAccountBalanceResponse: %+v", balResp)
	}
}

func TestFARC002_Services_ValidationAndEmptySeal(t *testing.T) {
	t.Parallel()

	tenantID := uuid.NewV7()
	emptySealChecksum := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	closer := NewCloserHandler(new(fakeWindowCloser{
		snaps: nil,
		seal: new(domain.WindowSeal{
			TenantID:        tenantID,
			WindowID:        "win-empty-001",
			MeterID:         synthMeterID,
			EventCount:      0,
			TotalMicrounits: 0,
			SealSHA256:      emptySealChecksum,
			SealedBy:        "closer",
			ClosedAt:        synthEpoch,
		}),
	}))

	resp, err := closer.CloseWindow(t.Context(), new(ingestv1.CloseWindowRequest{
		TenantId: tenantID.String(),
		WindowId: "win-empty-001",
	}))
	if err != nil {
		t.Fatalf("CloseWindow empty seal failed: %v", err)
	}
	if resp.GetPayloadChecksum() != emptySealChecksum || resp.GetEventCount() != 0 || len(resp.GetSnapshots()) != 0 {
		t.Fatalf("unexpected empty CloseWindow response: %+v", resp)
	}

	if _, cErr := NewCloserHandler(nil).CloseWindow(t.Context(), new(ingestv1.CloseWindowRequest{})); status.Code(cErr) != codes.Unavailable {
		t.Fatalf("expected Unavailable for unconfigured closer, got %v", cErr)
	}
	if _, cErr := closer.CloseWindow(t.Context(), nil); status.Code(cErr) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for nil CloseWindowRequest, got %v", cErr)
	}
	if _, cErr := closer.CloseWindow(t.Context(), new(ingestv1.CloseWindowRequest{TenantId: tenantID.String(), WindowId: "bad:win"})); status.Code(cErr) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for invalid window_id, got %v", cErr)
	}

	quota := NewQuotaHandler(new(fakeQuotaTopUpper), nil)
	if _, qErr := quota.TopUpQuota(t.Context(), new(ingestv1.TopUpQuotaRequest{
		TenantId:       tenantID.String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		AmountDelta:    0,
		IdempotencyKey: "idem-001",
	})); status.Code(qErr) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for non-positive amount_delta, got %v", qErr)
	}
	if _, qErr := NewQuotaHandler(nil, nil).TopUpQuota(t.Context(), new(ingestv1.TopUpQuotaRequest{})); status.Code(qErr) != codes.Unavailable {
		t.Fatalf("expected Unavailable for unconfigured quota service, got %v", qErr)
	}

	query := NewQueryHandler(new(fakeBalanceReader{view: nil}))
	if _, rErr := query.GetAccountBalance(t.Context(), new(ingestv1.GetAccountBalanceRequest{
		TenantId:  tenantID.String(),
		AccountId: synthAccountID,
	})); status.Code(rErr) != codes.NotFound {
		t.Fatalf("expected NotFound when balance view is nil, got %v", rErr)
	}
	if _, rErr := query.GetAccountBalance(t.Context(), new(ingestv1.GetAccountBalanceRequest{
		TenantId:  tenantID.String(),
		AccountId: synthAccountID,
		MeterId:   "bad{meter}",
	})); status.Code(rErr) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for invalid meter_id, got %v", rErr)
	}
	if _, rErr := NewQueryHandler(nil).GetAccountBalance(t.Context(), new(ingestv1.GetAccountBalanceRequest{})); status.Code(rErr) != codes.Unavailable {
		t.Fatalf("expected Unavailable for unconfigured query service, got %v", rErr)
	}
	if _, rErr := query.GetAccountBalance(t.Context(), nil); status.Code(rErr) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for nil query request, got %v", rErr)
	}
	if _, rErr := query.GetAccountBalance(t.Context(), new(ingestv1.GetAccountBalanceRequest{
		TenantId:  "bad-uuid",
		AccountId: synthAccountID,
	})); status.Code(rErr) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for bad tenant_id, got %v", rErr)
	}
	if _, rErr := query.GetAccountBalance(t.Context(), new(ingestv1.GetAccountBalanceRequest{
		TenantId:  tenantID.String(),
		AccountId: "bad:acct",
	})); status.Code(rErr) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for bad account_id, got %v", rErr)
	}
	if _, rErr := NewQueryHandler(new(fakeBalanceReader{err: domain.NewError(domain.CodeNotFound, "missing")})).GetAccountBalance(t.Context(), new(ingestv1.GetAccountBalanceRequest{
		TenantId:  tenantID.String(),
		AccountId: synthAccountID,
	})); status.Code(rErr) != codes.NotFound {
		t.Fatalf("expected NotFound from reader error, got %v", rErr)
	}

	idem := newFakeIdempotencyCoordinator()
	idem.mu.Lock()
	idem.records[fakeIdempotencyKey{tenantID: tenantID, idemKey: "idem-topup-inprog"}] = IdempotencyRecord{
		State:       "IN_PROGRESS",
		Fingerprint: topUpFingerprint(synthAccountID, synthMeterID, 100, "r"),
		Nonce:       "n1",
	}
	idem.mu.Unlock()

	quotaErrTop := NewQuotaHandler(new(fakeQuotaTopUpper{err: domain.NewError(domain.CodeNotFound, "acct missing")}), idem)
	if _, qErr := quotaErrTop.TopUpQuota(t.Context(), nil); status.Code(qErr) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for nil topup request, got %v", qErr)
	}
	if _, qErr := quotaErrTop.TopUpQuota(t.Context(), new(ingestv1.TopUpQuotaRequest{
		TenantId:       tenantID.String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		AmountDelta:    100,
		Reason:         "r",
		IdempotencyKey: "idem-topup-inprog",
	})); status.Code(qErr) != codes.Aborted {
		t.Fatalf("expected Aborted for IN_PROGRESS topup, got %v", qErr)
	}
	if _, qErr := quotaErrTop.TopUpQuota(t.Context(), new(ingestv1.TopUpQuotaRequest{
		TenantId:       tenantID.String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		AmountDelta:    100,
		Reason:         "r",
		IdempotencyKey: "idem-topup-fail-rel",
	})); status.Code(qErr) != codes.NotFound {
		t.Fatalf("expected NotFound when TopUpQuota fails, got %v", qErr)
	}
	if idem.releaseCalls.Load() != 1 {
		t.Fatalf("expected idempotency claim released on TopUpQuota failure, got %d", idem.releaseCalls.Load())
	}
}

func TestFNEW004_ControlPlaneServicesPropagateTraceContext(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
		_ = tp.Shutdown(context.WithoutCancel(t.Context()))
	})

	tenantID := uuid.NewV7()
	const wantTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	const traceparent = "00-" + wantTraceID + "-00f067aa0ba902b7-01"
	mdCtx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("traceparent", traceparent))

	closer := NewCloserHandler(new(fakeWindowCloser{
		seal: new(domain.WindowSeal{
			TenantID:   tenantID,
			WindowID:   "win-trace-001",
			MeterID:    synthMeterID,
			SealSHA256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			SealedBy:   "closer",
			ClosedAt:   synthEpoch,
		}),
	}))
	if _, err := closer.CloseWindow(mdCtx, new(ingestv1.CloseWindowRequest{
		TenantId: tenantID.String(),
		WindowId: "win-trace-001",
	})); err != nil {
		t.Fatalf("CloseWindow failed: %v", err)
	}

	quota := NewQuotaHandler(new(fakeQuotaTopUpper), nil)
	if _, err := quota.TopUpQuota(mdCtx, new(ingestv1.TopUpQuotaRequest{
		TenantId:       tenantID.String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		AmountDelta:    100,
		IdempotencyKey: "idem-trace-topup",
	})); err != nil {
		t.Fatalf("TopUpQuota failed: %v", err)
	}

	query := NewQueryHandler(new(fakeBalanceReader{
		view: new(AccountBalanceView{
			AccountID: synthAccountID,
			MeterID:   synthMeterID,
		}),
	}))
	if _, err := query.GetAccountBalance(mdCtx, new(ingestv1.GetAccountBalanceRequest{
		TenantId:  tenantID.String(),
		AccountId: synthAccountID,
		MeterId:   synthMeterID,
	})); err != nil {
		t.Fatalf("GetAccountBalance failed: %v", err)
	}

	spans := exporter.GetSpans()
	if len(spans) != 3 {
		t.Fatalf("expected 3 server spans (CloseWindow, TopUpQuota, GetAccountBalance), got %d", len(spans))
	}
	for _, sp := range spans {
		if got := sp.SpanContext.TraceID().String(); got != wantTraceID {
			t.Fatalf("span %q traceID = %q, want %q", sp.Name, got, wantTraceID)
		}
	}
}
