package grpcservice

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	jsonv2 "encoding/json/v2"
	"io"
	"net/url"
	"testing"
	"time"
	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
)

func newValidUsageReq(tenantID uuid.UUID) *ingestv1.IngestUsageRequest {
	return new(ingestv1.IngestUsageRequest{
		TenantId:       tenantID.String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		IdempotencyKey: "idem-synth-" + uuid.NewV7().String(),
		DeltaMicro:     10,
		EventTime:      timestamppb.Now(),
	})
}

func newValidStreamReq(tenantID uuid.UUID) *ingestv1.IngestStreamRequest {
	return new(ingestv1.IngestStreamRequest{
		TenantId:       tenantID.String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		IdempotencyKey: "idem-stream-synth-" + uuid.NewV7().String(),
		DeltaMicro:     10,
		EventTime:      timestamppb.Now(),
	})
}

func signTestHS256JWT(t *testing.T, secret []byte, alg string, tenantID string, exp int64) string {
	t.Helper()
	hdrBytes, err := jsonv2.Marshal(new(jwtHeader{Alg: alg}))
	if err != nil {
		t.Fatalf("marshal jwt header: %v", err)
	}
	claimsBytes, err := jsonv2.Marshal(new(jwtClaims{TenantID: tenantID, Exp: exp}))
	if err != nil {
		t.Fatalf("marshal jwt claims: %v", err)
	}
	signingInput := base64.RawURLEncoding.EncodeToString(hdrBytes) + "." + base64.RawURLEncoding.EncodeToString(claimsBytes)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(signingInput))
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestFSEC001_TokenAuthUnaryAndStreamAndHealthExemption(t *testing.T) {
	t.Parallel()

	tenantA := uuid.NewV7()
	tenantB := uuid.NewV7()
	secret := []byte("synth-hmac-secret-32-bytes-0001")
	staticTok := "tok-static-tenant-a"
	jwtTok := signTestHS256JWT(t, secret, jwtAlgHS256, tenantA.String(), time.Now().Add(time.Hour).Unix())
	expiredJWT := signTestHS256JWT(t, secret, jwtAlgHS256, tenantA.String(), time.Now().Add(-time.Minute).Unix())
	wrongAlgJWT := signTestHS256JWT(t, secret, "none", tenantA.String(), time.Now().Add(time.Hour).Unix())

	pki := generateTestPKI(t, tenantA)
	auth := NewMultiAuthenticator(
		NewStaticTokenAuthenticator(map[string]uuid.UUID{staticTok: tenantA}),
		NewHMACTokenAuthenticator(secret),
	)

	handler := NewIngestHandler(new(fakeAdmission), new(fakeProducer), nil, nil, nil)
	srv := startTestServer(t, handler, ServerConfig{
		Authenticator: auth,
		TLS: TLSConfig{
			CertFile: pki.serverCertFile,
			KeyFile:  pki.serverKeyFile,
		},
	})

	conn, ctx := dialTestTLS13Conn(t, srv.Addr(), pki.caPool, 5*time.Second)

	hResp, err := healthpb.NewHealthClient(conn).Check(ctx, new(healthpb.HealthCheckRequest{Service: ingestServiceName}))
	if err != nil || hResp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("expected unauthenticated health check to succeed, got resp=%v err=%v", hResp, err)
	}

	client := ingestv1.NewIngestServiceClient(conn)

	unaryCases := [...]struct {
		md       metadata.MD
		name     string
		tenantID uuid.UUID
		wantCode codes.Code
	}{
		{
			name:     "unauthenticated_missing_metadata",
			tenantID: tenantA,
			wantCode: codes.Unauthenticated,
		},
		{
			name:     "invalid_token",
			md:       metadata.Pairs("authorization", "Bearer wrong-token"),
			tenantID: tenantA,
			wantCode: codes.Unauthenticated,
		},
		{
			name:     "expired_jwt_rejected",
			md:       metadata.Pairs("authorization", "Bearer "+expiredJWT),
			tenantID: tenantA,
			wantCode: codes.Unauthenticated,
		},
		{
			name:     "unsupported_alg_jwt_rejected",
			md:       metadata.Pairs("authorization", "Bearer "+wrongAlgJWT),
			tenantID: tenantA,
			wantCode: codes.Unauthenticated,
		},
		{
			name:     "cross_tenant_spoofing_permission_denied",
			md:       metadata.Pairs("x-api-key", staticTok),
			tenantID: tenantB,
			wantCode: codes.PermissionDenied,
		},
		{
			name:     "valid_static_api_key_admitted",
			md:       metadata.Pairs("x-api-key", staticTok),
			tenantID: tenantA,
			wantCode: codes.OK,
		},
		{
			name:     "valid_hs256_jwt_admitted",
			md:       metadata.Pairs("authorization", "Bearer "+jwtTok),
			tenantID: tenantA,
			wantCode: codes.OK,
		},
	}

	for _, tc := range unaryCases {
		t.Run("unary_"+tc.name, func(t *testing.T) {
			callCtx := ctx
			if tc.md != nil {
				callCtx = metadata.NewOutgoingContext(ctx, tc.md)
			}
			resp, callErr := client.IngestUsage(callCtx, newValidUsageReq(tc.tenantID))
			if status.Code(callErr) != tc.wantCode {
				t.Fatalf("got code %v (%v), want %v", status.Code(callErr), callErr, tc.wantCode)
			}
			if tc.wantCode == codes.OK && !resp.GetAdmitted() {
				t.Fatalf("expected admitted=true, got %+v", resp)
			}
		})
	}

	t.Run("stream_unauthenticated_rejected", func(t *testing.T) {
		stream, sErr := client.IngestStream(ctx)
		if sErr == nil {
			_ = stream.Send(newValidStreamReq(tenantA))
			_, sErr = stream.CloseAndRecv()
		}
		if status.Code(sErr) != codes.Unauthenticated {
			t.Fatalf("expected Unauthenticated on unauthenticated stream, got %v", sErr)
		}
	})

	t.Run("stream_cross_tenant_item_rejected", func(t *testing.T) {
		authCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+jwtTok))
		stream, sErr := client.IngestStream(authCtx)
		if sErr != nil {
			t.Fatalf("open stream: %v", sErr)
		}
		_ = stream.Send(newValidStreamReq(tenantB))
		_, recvErr := stream.CloseAndRecv()
		if status.Code(recvErr) != codes.PermissionDenied {
			t.Fatalf("expected PermissionDenied on cross-tenant stream item, got %v", recvErr)
		}
	})

	t.Run("stream_matching_tenant_admitted", func(t *testing.T) {
		authCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+jwtTok))
		stream, sErr := client.IngestStream(authCtx)
		if sErr != nil {
			t.Fatalf("open stream: %v", sErr)
		}
		if sendErr := stream.Send(newValidStreamReq(tenantA)); sendErr != nil {
			t.Fatalf("send stream item: %v", sendErr)
		}
		resp, recvErr := stream.CloseAndRecv()
		if recvErr != nil {
			t.Fatalf("CloseAndRecv: %v", recvErr)
		}
		if resp.GetAdmittedCount() != 1 {
			t.Fatalf("expected AdmittedCount=1, got %d", resp.GetAdmittedCount())
		}
	})
}

func TestFSEC001_HandlerDirectCrossTenantContextRejected(t *testing.T) {
	t.Parallel()

	tenantA := uuid.NewV7()
	tenantB := uuid.NewV7()
	handler := NewIngestHandler(new(fakeAdmission), new(fakeProducer), nil, nil, nil)
	ctx := WithAuthenticatedTenant(t.Context(), tenantA)

	if _, err := handler.IngestUsage(ctx, newValidUsageReq(tenantB)); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied from handler.IngestUsage, got %v", err)
	}

	stream := newFakeIngestStream(t, []*ingestv1.IngestStreamRequest{newValidStreamReq(tenantB)}, io.EOF)
	stream.ctxFn = func() context.Context { return ctx }
	if err := handler.IngestStream(stream); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied from handler.IngestStream, got %v", err)
	}
}

func TestFSEC001_MTLSAuthenticatorCertificateFallbacks(t *testing.T) {
	t.Parallel()

	tenantID := uuid.NewV7()
	mtls := NewMTLSAuthenticator()

	if _, err := mtls.Authenticate(t.Context()); err == nil {
		t.Fatal("expected error without peer TLS info")
	}
	if _, ok := AuthenticatedTenantFromContext(t.Context()); ok {
		t.Fatal("expected false for empty context")
	}

	certCases := [...]struct {
		cert   *x509.Certificate
		name   string
		wantOK bool
	}{
		{
			name: "spiffe_uri_san",
			cert: new(x509.Certificate{
				URIs: []*url.URL{{Scheme: spiffeScheme, Host: "lateledger.local", Path: "/tenant/" + tenantID.String() + "/workload"}},
			}),
			wantOK: true,
		},
		{
			name: "common_name_uuid",
			cert: new(x509.Certificate{
				Subject: pkix.Name{CommonName: tenantID.String()},
			}),
			wantOK: true,
		},
		{
			name: "ou_uuid",
			cert: new(x509.Certificate{
				Subject: pkix.Name{OrganizationalUnit: []string{tenantID.String()}},
			}),
			wantOK: true,
		},
		{
			name: "unparseable_cert_rejected",
			cert: new(x509.Certificate{
				Subject: pkix.Name{CommonName: "not-a-uuid"},
			}),
			wantOK: false,
		},
	}

	for _, tc := range certCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := peer.NewContext(t.Context(), new(peer.Peer{
				AuthInfo: credentials.TLSInfo{
					State: tls.ConnectionState{
						VerifiedChains: [][]*x509.Certificate{{tc.cert}},
					},
				},
			}))
			gotID, err := mtls.Authenticate(ctx)
			if tc.wantOK {
				if err != nil || gotID != tenantID {
					t.Fatalf("got (%v, %v), want (%v, nil)", gotID, err, tenantID)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error for %s, got %v", tc.name, gotID)
			}
		})
	}
}
