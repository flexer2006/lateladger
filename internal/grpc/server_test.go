package grpcservice

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
	"uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/netutil"
)

const (
	testLoopbackAddr     = "127.0.0.1:0"
	minServerOptionCount = 8
	testFileModePrivate  = 0o600
	testCertValidity     = time.Hour
)

func shutdownTestServer(t *testing.T, srv *Server, errCh <-chan error) {
	t.Helper()
	srv.GracefulStop()
	select {
	case err := <-errCh:
		if err != nil {
			t.Errorf("unexpected server exit error: %v", err)
		}
	case <-time.After(2 * time.Second):
		srv.Stop()
		t.Errorf("server failed to stop within 2s")
	}
}

func startTestServer(t *testing.T, handler ingestv1.IngestServiceServer, cfg ServerConfig) *Server {
	t.Helper()
	srv, err := NewServerWithConfig(t.Context(), testLoopbackAddr, handler, nil, cfg)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	serverErrCh := make(chan error, 1)
	var shutdownOnce sync.Once
	shutdown := func() {
		shutdownOnce.Do(func() {
			shutdownTestServer(t, srv, serverErrCh)
		})
	}
	go func() {
		serverErrCh <- srv.Serve()
	}()
	t.Cleanup(shutdown)
	return srv
}

type testPKIBundle struct {
	caCert         *x509.Certificate
	caPool         *x509.CertPool
	caFile         string
	serverCertFile string
	serverKeyFile  string
	clientCertFile string
	clientKeyFile  string
	untrustedCert  string
	untrustedKey   string
	clientTenantID uuid.UUID
}

func writePEMFile(t *testing.T, path, blockType string, derBytes []byte) {
	t.Helper()
	data := pem.EncodeToMemory(new(pem.Block{Type: blockType, Bytes: derBytes}))
	if err := os.WriteFile(path, data, testFileModePrivate); err != nil {
		t.Fatalf("write PEM %s: %v", path, err)
	}
}

func generateTestPKI(t *testing.T, tenantID uuid.UUID) testPKIBundle {
	t.Helper()
	dir := t.TempDir()
	now := time.Now().UTC()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTmpl := new(x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "lateledger-synth-ca"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(testCertValidity),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	})
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	caFile := filepath.Join(dir, "ca.crt")
	writePEMFile(t, caFile, "CERTIFICATE", caDER)

	caPool := x509.NewCertPool()
	caPool.AddCert(caCert)

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate server key: %v", err)
	}
	srvTmpl := new(x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "lateledger-synth-srv"},
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(testCertValidity),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
		DNSNames:     []string{"localhost"},
	})
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create server cert: %v", err)
	}
	srvKeyDER, err := x509.MarshalECPrivateKey(srvKey)
	if err != nil {
		t.Fatalf("marshal server key: %v", err)
	}
	serverCertFile := filepath.Join(dir, "server.crt")
	serverKeyFile := filepath.Join(dir, "server.key")
	writePEMFile(t, serverCertFile, "CERTIFICATE", srvDER)
	writePEMFile(t, serverKeyFile, "EC PRIVATE KEY", srvKeyDER)

	cliKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate client key: %v", err)
	}
	spiffeURI := new(url.URL{Scheme: spiffeScheme, Host: "lateledger.local", Path: "/tenant/" + tenantID.String()})
	cliTmpl := new(x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "client-synth"},
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(testCertValidity),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		URIs:         []*url.URL{spiffeURI},
	})
	cliDER, err := x509.CreateCertificate(rand.Reader, cliTmpl, caCert, &cliKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create client cert: %v", err)
	}
	cliKeyDER, err := x509.MarshalECPrivateKey(cliKey)
	if err != nil {
		t.Fatalf("marshal client key: %v", err)
	}
	clientCertFile := filepath.Join(dir, "client.crt")
	clientKeyFile := filepath.Join(dir, "client.key")
	writePEMFile(t, clientCertFile, "CERTIFICATE", cliDER)
	writePEMFile(t, clientKeyFile, "EC PRIVATE KEY", cliKeyDER)

	rogueCAKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate rogue CA key: %v", err)
	}
	rogueCATmpl := new(x509.Certificate{
		SerialNumber:          big.NewInt(10),
		Subject:               pkix.Name{CommonName: "rogue-synth-ca"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(testCertValidity),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	})
	rogueCADER, err := x509.CreateCertificate(rand.Reader, rogueCATmpl, rogueCATmpl, &rogueCAKey.PublicKey, rogueCAKey)
	if err != nil {
		t.Fatalf("create rogue CA cert: %v", err)
	}
	rogueCACert, err := x509.ParseCertificate(rogueCADER)
	if err != nil {
		t.Fatalf("parse rogue CA cert: %v", err)
	}
	untrustedKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate untrusted key: %v", err)
	}
	untrustedTmpl := new(x509.Certificate{
		SerialNumber: big.NewInt(11),
		Subject:      pkix.Name{CommonName: tenantID.String()},
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(testCertValidity),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	untrustedDER, err := x509.CreateCertificate(rand.Reader, untrustedTmpl, rogueCACert, &untrustedKey.PublicKey, rogueCAKey)
	if err != nil {
		t.Fatalf("create untrusted cert: %v", err)
	}
	untrustedKeyDER, err := x509.MarshalECPrivateKey(untrustedKey)
	if err != nil {
		t.Fatalf("marshal untrusted key: %v", err)
	}
	untrustedCertFile := filepath.Join(dir, "untrusted.crt")
	untrustedKeyFile := filepath.Join(dir, "untrusted.key")
	writePEMFile(t, untrustedCertFile, "CERTIFICATE", untrustedDER)
	writePEMFile(t, untrustedKeyFile, "EC PRIVATE KEY", untrustedKeyDER)

	return testPKIBundle{
		caCert:         caCert,
		caPool:         caPool,
		caFile:         caFile,
		serverCertFile: serverCertFile,
		serverKeyFile:  serverKeyFile,
		clientCertFile: clientCertFile,
		clientKeyFile:  clientKeyFile,
		untrustedCert:  untrustedCertFile,
		untrustedKey:   untrustedKeyFile,
		clientTenantID: tenantID,
	}
}

func TestServer_StartupAndGracefulStop(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, service string
		cfg           ServerConfig
		wantStatus    healthpb.HealthCheckResponse_ServingStatus
	}{
		{
			name:    "loopback_dev_plaintext_ingest_service_serving",
			service: ingestServiceName,
			cfg: ServerConfig{
				TLS: TLSConfig{InsecureDevPlaintext: true},
			},
			wantStatus: healthpb.HealthCheckResponse_SERVING,
		},
		{
			name:    "loopback_dev_plaintext_overall_health_serving",
			service: "",
			cfg: func() ServerConfig {
				c := DefaultServerConfig()
				c.TLS.InsecureDevPlaintext = true
				return c
			}(),
			wantStatus: healthpb.HealthCheckResponse_SERVING,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := NewIngestHandler(new(fakeAdmission), new(fakeProducer), nil, nil, nil)
			srv, err := NewServerWithConfig(t.Context(), testLoopbackAddr, handler, nil, tt.cfg)
			if err != nil {
				t.Fatalf("failed to create server: %v", err)
			}

			serverErrCh := make(chan error, 1)
			var shutdownOnce sync.Once
			shutdown := func() {
				shutdownOnce.Do(func() {
					shutdownTestServer(t, srv, serverErrCh)
				})
			}
			go func() {
				serverErrCh <- srv.Serve()
			}()
			t.Cleanup(shutdown)

			addr := srv.Addr()
			if addr == "" {
				t.Fatal("expected non-empty server address")
			}

			conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatalf("failed to connect to server: %v", err)
			}
			t.Cleanup(func() {
				_ = conn.Close()
			})

			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()

			healthClient := healthpb.NewHealthClient(conn)
			resp, err := healthClient.Check(ctx, new(healthpb.HealthCheckRequest{
				Service: tt.service,
			}))
			if err != nil {
				t.Fatalf("health check failed: %v", err)
			}
			if resp.Status != tt.wantStatus {
				t.Fatalf("expected %v status, got: %v", tt.wantStatus, resp.Status)
			}

			_ = conn.Close()
			shutdown()

			for _, svc := range [...]string{"", ingestServiceName} {
				checkResp, checkErr := srv.healthSrv.Check(t.Context(), new(healthpb.HealthCheckRequest{Service: svc}))
				if checkErr != nil {
					t.Fatalf("healthSrv.Check(%q) after shutdown failed: %v", svc, checkErr)
				}
				if checkResp.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
					t.Fatalf("healthSrv.Check(%q) after shutdown = %v, want NOT_SERVING", svc, checkResp.GetStatus())
				}
			}
		})
	}
}

func TestServer_DefaultServerOptionsAndSocketConfig(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name         string
		cfg          ServerConfig
		wantKeepIdle time.Duration
	}{
		{
			name: "loopback_dev_plaintext_default_keepalive",
			cfg: ServerConfig{
				TLS: TLSConfig{InsecureDevPlaintext: true},
			},
			wantKeepIdle: netutil.DefaultTCPKeepAlivePeriod,
		},
		{
			name: "custom_tcp_keepalive_period",
			cfg: ServerConfig{
				TCPKeepAlivePeriod: 90 * time.Second,
				TLS:                TLSConfig{InsecureDevPlaintext: true},
			},
			wantKeepIdle: 90 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if len(baseServerOptions(DefaultServerConfig())) < minServerOptionCount {
				t.Fatalf("expected at least %d default server options, got %d", minServerOptionCount, len(baseServerOptions(DefaultServerConfig())))
			}
			opts, optErr := ServerOptionsFromConfig(tt.cfg)
			if optErr != nil {
				t.Fatalf("ServerOptionsFromConfig failed: %v", optErr)
			}
			if len(opts) < minServerOptionCount {
				t.Fatalf("expected at least %d options, got %d", minServerOptionCount, len(opts))
			}

			handler := NewIngestHandler(new(fakeAdmission), new(fakeProducer), nil, nil, nil)
			srv, err := NewServerWithConfig(t.Context(), testLoopbackAddr, handler, nil, tt.cfg)
			if err != nil {
				t.Fatalf("failed to create server with socket config: %v", err)
			}
			t.Cleanup(srv.Stop)

			if srv.Addr() == "" {
				t.Fatal("expected non-empty listening address")
			}
			if srv.grpcServer == nil {
				t.Fatal("expected non-nil grpcServer")
			}

			want := netutil.DefaultTCPOptions()
			want.KeepIdle = tt.wantKeepIdle
			if verifyErr := netutil.VerifyListenerOptions(srv.listener, want); verifyErr != nil {
				t.Fatalf("VerifyListenerOptions failed: %v", verifyErr)
			}
		})
	}
}

func TestFSEC001_ServerFailsClosedWithoutTLS(t *testing.T) {
	t.Parallel()

	handler := NewIngestHandler(new(fakeAdmission), new(fakeProducer), nil, nil, nil)
	if srv, err := NewServerWithConfig(t.Context(), testLoopbackAddr, handler, nil, DefaultServerConfig()); err == nil {
		srv.Stop()
		t.Fatal("expected NewServerWithConfig with DefaultServerConfig (no TLS, no InsecureDevPlaintext) to fail closed")
	}
	if _, err := ServerOptionsFromConfig(ServerConfig{}); err == nil {
		t.Fatal("expected ServerOptionsFromConfig(zero) to fail closed")
	}
}

func TestFSEC001_InsecureDevPlaintextLoopbackOnly(t *testing.T) {
	t.Parallel()

	handler := NewIngestHandler(new(fakeAdmission), new(fakeProducer), nil, nil, nil)

	disallowedAddrs := [...]string{
		"0.0.0.0:0",
		":8443",
		"[::]:8443",
		"192.0.2.10:8443",
		"203.0.113.5:8443",
		"ingest.synth.invalid:8443",
	}
	for _, addr := range disallowedAddrs {
		t.Run("reject_"+addr, func(t *testing.T) {
			t.Parallel()
			cfg := ServerConfig{
				ListenAddr: addr,
				TLS:        TLSConfig{InsecureDevPlaintext: true},
			}
			if _, err := ServerOptionsFromConfig(cfg); err == nil {
				t.Fatalf("expected ServerOptionsFromConfig for non-loopback addr %q to fail closed", addr)
			}
			if srv, err := NewServerWithConfig(t.Context(), addr, handler, nil, cfg); err == nil {
				srv.Stop()
				t.Fatalf("expected non-loopback addr %q with InsecureDevPlaintext to fail closed", addr)
			}
		})
	}

	allowedOptionAddrs := [...]string{
		"127.0.0.1:0",
		"[::1]:0",
		"127.0.0.2:8443",
		"localhost:0",
	}
	for _, addr := range allowedOptionAddrs {
		t.Run("allow_opts_"+addr, func(t *testing.T) {
			t.Parallel()
			cfg := ServerConfig{
				ListenAddr: addr,
				TLS:        TLSConfig{InsecureDevPlaintext: true},
			}
			if _, err := ServerOptionsFromConfig(cfg); err != nil {
				t.Fatalf("expected loopback addr %q with InsecureDevPlaintext to succeed: %v", addr, err)
			}
		})
	}

	allowedBindAddrs := [...]string{
		"127.0.0.1:0",
		"localhost:0",
	}
	for _, addr := range allowedBindAddrs {
		t.Run("allow_bind_"+addr, func(t *testing.T) {
			t.Parallel()
			cfg := ServerConfig{TLS: TLSConfig{InsecureDevPlaintext: true}}
			srv, err := NewServerWithConfig(t.Context(), addr, handler, nil, cfg)
			if err != nil {
				t.Fatalf("expected loopback addr %q with InsecureDevPlaintext to succeed: %v", addr, err)
			}
			srv.Stop()
		})
	}
}

func TestFSEC001_TLSConfigValidationFailures(t *testing.T) {
	t.Parallel()

	tenantID := uuid.NewV7()
	pki := generateTestPKI(t, tenantID)
	auth := NewStaticTokenAuthenticator(map[string]uuid.UUID{"tok-synth": tenantID})

	cases := [...]struct {
		name string
		cfg  ServerConfig
	}{
		{
			name: "missing_authenticator_with_tls",
			cfg: ServerConfig{
				TLS: TLSConfig{CertFile: pki.serverCertFile, KeyFile: pki.serverKeyFile},
			},
		},
		{
			name: "missing_key_file",
			cfg: ServerConfig{
				Authenticator: auth,
				TLS:           TLSConfig{CertFile: pki.serverCertFile},
			},
		},
		{
			name: "require_client_cert_without_ca_file",
			cfg: ServerConfig{
				Authenticator: auth,
				TLS:           TLSConfig{CertFile: pki.serverCertFile, KeyFile: pki.serverKeyFile, RequireClientCert: true},
			},
		},
		{
			name: "conflicting_insecure_dev_and_cert",
			cfg: ServerConfig{
				TLS: TLSConfig{CertFile: pki.serverCertFile, InsecureDevPlaintext: true},
			},
		},
		{
			name: "invalid_ca_pem_file",
			cfg: ServerConfig{
				Authenticator: auth,
				TLS:           TLSConfig{CertFile: pki.serverCertFile, KeyFile: pki.serverKeyFile, ClientCAFile: pki.serverKeyFile, RequireClientCert: true},
			},
		},
		{
			name: "missing_cert_path",
			cfg: ServerConfig{
				Authenticator: auth,
				TLS:           TLSConfig{CertFile: filepath.Join(t.TempDir(), "missing.crt"), KeyFile: pki.serverKeyFile},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := ServerOptionsFromConfig(tc.cfg); err == nil {
				t.Fatalf("expected ServerOptionsFromConfig to fail closed for %s", tc.name)
			}
		})
	}
}

func TestFSEC001_TLS13AndMTLSAndReflectionGate(t *testing.T) {
	t.Parallel()

	tenantID := uuid.NewV7()
	pki := generateTestPKI(t, tenantID)
	handler := NewIngestHandler(new(fakeAdmission), new(fakeProducer), nil, nil, nil)

	srv := startTestServer(t, handler, ServerConfig{
		Authenticator: NewMTLSAuthenticator(),
		TLS: TLSConfig{
			CertFile:          pki.serverCertFile,
			KeyFile:           pki.serverKeyFile,
			ClientCAFile:      pki.caFile,
			RequireClientCert: true,
		},
	})

	//nolint:gosec // Intentionally uses TLS 1.2 max version to verify server rejects legacy TLS.
	conn12, ctx12 := dialTestTLSConn(t, srv.Addr(), &tls.Config{
		RootCAs:    pki.caPool,
		MaxVersion: tls.VersionTLS12,
	}, time.Second)
	if _, hErr := healthpb.NewHealthClient(conn12).Check(ctx12, new(healthpb.HealthCheckRequest{})); hErr == nil {
		t.Fatal("expected TLS 1.2 client connection to fail against TLS 1.3 server")
	}

	untrustedCert, err := tls.LoadX509KeyPair(pki.untrustedCert, pki.untrustedKey)
	if err != nil {
		t.Fatalf("load untrusted keypair: %v", err)
	}
	connUntrusted, ctxUntrusted := dialTestTLS13Conn(t, srv.Addr(), pki.caPool, time.Second, untrustedCert)
	if _, hErr := healthpb.NewHealthClient(connUntrusted).Check(ctxUntrusted, new(healthpb.HealthCheckRequest{})); hErr == nil {
		t.Fatal("expected untrusted client certificate to fail mTLS handshake")
	}

	validClientCert, err := tls.LoadX509KeyPair(pki.clientCertFile, pki.clientKeyFile)
	if err != nil {
		t.Fatalf("load valid client keypair: %v", err)
	}
	connValid, ctxValid := dialTestTLS13Conn(t, srv.Addr(), pki.caPool, 2*time.Second, validClientCert)

	hResp, err := healthpb.NewHealthClient(connValid).Check(ctxValid, new(healthpb.HealthCheckRequest{Service: ingestServiceName}))
	if err != nil || hResp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("valid mTLS health check failed: resp=%v err=%v", hResp, err)
	}

	refClient := reflectionpb.NewServerReflectionClient(connValid)
	refStream, err := refClient.ServerReflectionInfo(ctxValid)
	if err == nil {
		_ = refStream.Send(&reflectionpb.ServerReflectionRequest{MessageRequest: &reflectionpb.ServerReflectionRequest_ListServices{ListServices: ""}})
		_, recvErr := refStream.Recv()
		if status.Code(recvErr) != codes.Unimplemented {
			t.Fatalf("expected reflection disabled (Unimplemented) by default, got %v", recvErr)
		}
	}

	ingestClient := ingestv1.NewIngestServiceClient(connValid)
	resp, err := ingestClient.IngestUsage(ctxValid, newValidUsageReq(tenantID))
	if err != nil || !resp.GetAdmitted() {
		t.Fatalf("valid mTLS IngestUsage failed: resp=%v err=%v", resp, err)
	}

	otherTenant := uuid.NewV7()
	_, err = ingestClient.IngestUsage(ctxValid, newValidUsageReq(otherTenant))
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for spoofed tenant_id under mTLS, got %v", err)
	}

	refEnabledSrv := startTestServer(t, handler, ServerConfig{
		ReflectionEnabled: true,
		TLS:               TLSConfig{InsecureDevPlaintext: true},
	})
	refConn, err := grpc.NewClient(refEnabledSrv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("NewClient reflection enabled: %v", err)
	}
	t.Cleanup(func() { _ = refConn.Close() })
	refStream2, err := reflectionpb.NewServerReflectionClient(refConn).ServerReflectionInfo(ctxValid)
	if err != nil {
		t.Fatalf("ServerReflectionInfo failed: %v", err)
	}
	if sendErr := refStream2.Send(&reflectionpb.ServerReflectionRequest{MessageRequest: &reflectionpb.ServerReflectionRequest_ListServices{ListServices: ""}}); sendErr != nil {
		t.Fatalf("reflection send failed: %v", sendErr)
	}
	if _, recvErr := refStream2.Recv(); recvErr != nil {
		t.Fatalf("expected reflection enabled when ReflectionEnabled=true, got %v", recvErr)
	}
}
