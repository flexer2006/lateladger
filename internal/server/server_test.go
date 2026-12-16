package server

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/internal/closer"
	"github.com/flexer2006/lateledger/internal/config"
	"github.com/flexer2006/lateledger/internal/domain"
	grpcservice "github.com/flexer2006/lateledger/internal/grpc"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

const (
	testNetworkTCP        = "tcp"
	testLoopbackHost      = "127.0.0.1"
	testLoopbackEphemeral = "127.0.0.1:0"
	testRedisAddr         = "127.0.0.1:6379"
	testKafkaBroker       = "127.0.0.1:9092"
	testSynthDBPort       = 5432
	testUnreachablePort1  = 59999
	testUnreachablePort2  = 59998
	testFileModePrivate   = 0o600
	testSynthRedactMarker = "redact-synth-002"
)

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	lis, err := new(net.ListenConfig).Listen(t.Context(), testNetworkTCP, testLoopbackEphemeral)
	if err != nil {
		t.Fatalf("failed to reserve loopback port: %v", err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

func freeTCPPort(t *testing.T, address string) int {
	t.Helper()
	lis, err := new(net.ListenConfig).Listen(t.Context(), testNetworkTCP, address)
	if err != nil {
		t.Fatalf("failed to reserve TCP port on %q: %v", address, err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("failed to parse reserved address %q: %v", addr, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("failed to parse port %q: %v", portStr, err)
	}
	return port
}

func testPostgresDSN(port int) string {
	return fmt.Sprintf("postgres://role-synth:tok-synth-001@127.0.0.1:%d/db_synth?sslmode=disable", port)
}

func newTestServerConfig(t *testing.T, pgPort int) *config.Config {
	t.Helper()
	cfg := config.DefaultConfig()
	cfg.Server.Host = testLoopbackHost
	cfg.Server.GRPCPort = 0
	cfg.Server.MetricsPort = 0
	cfg.Server.TLS.InsecureDevPlaintext = true
	cfg.Database.URL = testPostgresDSN(pgPort)
	cfg.Redis.Addr = testRedisAddr
	cfg.Kafka.Brokers = []string{testKafkaBroker}
	return cfg
}

func TestRun_ConfigErrors(t *testing.T) {
	t.Parallel()

	malformedCfg := newTestServerConfig(t, testSynthDBPort)
	malformedCfg.Database.URL = "postgres://role-synth:" + testSynthRedactMarker + "%zz@db.invalid:notaport/db_synth"

	migrateCfg := newTestServerConfig(t, testSynthDBPort)
	migrateCfg.Mode = config.ModeMigrate

	replayCfg := newTestServerConfig(t, testSynthDBPort)
	replayCfg.Mode = config.ModeReplay

	tests := [...]struct {
		cfg                         *config.Config
		name, wantErr, forbidSubstr string
	}{
		{
			name:    "nil_config",
			cfg:     nil,
			wantErr: "config must not be nil",
		},
		{
			name:    "invalid_empty_config",
			cfg:     new(config.Config),
			wantErr: "invalid configuration",
		},
		{
			name:         "malformed_database_url_never_leaks_password",
			cfg:          malformedCfg,
			wantErr:      "invalid configuration",
			forbidSubstr: testSynthRedactMarker,
		},
		{
			name:    "migrate_mode_rejected_in_server_run",
			cfg:     migrateCfg,
			wantErr: "is not a server runtime mode",
		},
		{
			name:    "replay_mode_rejected_in_server_run",
			cfg:     replayCfg,
			wantErr: "is not a server runtime mode",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := Run(t.Context(), tc.cfg)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("expected error containing %q, got: %v", tc.wantErr, err)
			}
			if tc.forbidSubstr != "" && strings.Contains(err.Error(), tc.forbidSubstr) {
				t.Fatalf("plaintext DSN password leaked in server.Run error: %v", err)
			}
		})
	}
}

func TestRun_ConnectionFailure(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name   string
		pgPort int
	}{
		{
			name:   "unreachable_postgres",
			pgPort: testUnreachablePort1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := newTestServerConfig(t, tc.pgPort)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			t.Cleanup(cancel)

			if err := Run(ctx, cfg); err == nil {
				t.Fatal("expected error connecting to unreachable database, got nil")
			}
		})
	}
}

func TestRun_SequentialCallsNoPanic(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name               string
		iterations, pgPort int
	}{
		{
			name:       "sequential_restarts_no_panic",
			iterations: 3,
			pgPort:     testUnreachablePort2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := newTestServerConfig(t, tc.pgPort)
			for i := range tc.iterations {
				ctx, cancel := context.WithTimeout(t.Context(), 1*time.Second)
				runErr := Run(ctx, cfg)
				cancel()
				if runErr == nil {
					t.Fatalf("run %d: expected error connecting to unreachable database, got nil", i)
				}
			}
		})
	}
}

func TestRun_PprofDisabledByDefaultAndNonLoopbackRejected(t *testing.T) {
	t.Parallel()

	defaultCfg := config.DefaultConfig()
	if defaultCfg.Telemetry.PprofEnabled {
		t.Fatal("expected Telemetry.PprofEnabled to default to false")
	}

	nonLoopbackAddrs := [...]string{
		"0.0.0.0:6060",
		"[::]:6060",
		":6060",
		"192.0.2.1:6060",
		"203.0.113.10:6060",
	}
	for _, addr := range nonLoopbackAddrs {
		t.Run(addr, func(t *testing.T) {
			t.Parallel()

			cfg := newTestServerConfig(t, testSynthDBPort)
			cfg.Telemetry.PprofEnabled = true
			cfg.Telemetry.PprofAddr = addr

			runErr := Run(t.Context(), cfg)
			if runErr == nil {
				t.Fatalf("expected Run with non-loopback pprof addr %q to fail closed, got nil", addr)
			}
			if !strings.Contains(runErr.Error(), "invalid configuration") {
				t.Errorf("expected invalid configuration error for %q, got: %v", addr, runErr)
			}
		})
	}
}

func TestRun_PprofEnabledLoopbackLifecycle(t *testing.T) {
	t.Parallel()

	pprofAddr := freeLoopbackAddr(t)
	cfg := newTestServerConfig(t, testSynthDBPort)
	cfg.Mode = config.ModeIngest
	cfg.Server.Host = testLoopbackHost
	cfg.Server.GRPCPort = 0
	cfg.Server.MetricsPort = 0
	cfg.Server.ShutdownTimeout = 2 * time.Second
	cfg.Database.MinConns = 0
	cfg.Telemetry.PprofEnabled = true
	cfg.Telemetry.PprofAddr = pprofAddr

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	runDone := make(chan error, 1)
	go func() {
		runDone <- Run(ctx, cfg)
	}()

	client := new(http.Client{Timeout: 500 * time.Millisecond})
	t.Cleanup(client.CloseIdleConnections)
	pprofURL := "http://" + pprofAddr + "/debug/pprof/"

	var scraped bool
	timer := time.NewTimer(time.Millisecond)
	t.Cleanup(func() { timer.Stop() })
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, pprofURL, nil)
		if reqErr != nil {
			t.Fatalf("failed creating request: %v", reqErr)
		}
		resp, doErr := client.Do(req)
		if doErr == nil {
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr == nil && resp.StatusCode == http.StatusOK && strings.Contains(string(body), "profiles") {
				scraped = true
				break
			}
		}
		timer.Reset(time.Millisecond)
		select {
		case <-t.Context().Done():
			t.Fatalf("context canceled waiting for loopback pprof server: %v", t.Context().Err())
		case <-timer.C:
		}
	}
	if !scraped {
		t.Fatalf("timed out waiting for loopback pprof server at %s", pprofURL)
	}

	cancel()

	select {
	case runErr := <-runDone:
		if runErr != nil {
			t.Fatalf("expected clean graceful shutdown from Run, got error: %v", runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Run to shut down PprofServer")
	}

	postReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, pprofURL, nil)
	if err != nil {
		t.Fatalf("failed creating post-shutdown request: %v", err)
	}
	if postResp, postErr := client.Do(postReq); postErr == nil {
		_ = postResp.Body.Close()
		t.Error("expected loopback pprof endpoint to be closed after Run shutdown")
	}
}

func TestBuildHealthcheckURL(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, host, want string
		port             int
	}{
		{name: "empty host maps to loopback", host: "", port: 9090, want: "http://127.0.0.1:9090/healthz"},
		{name: "wildcard ipv4 maps to loopback", host: "0.0.0.0", port: 9191, want: "http://127.0.0.1:9191/healthz"},
		{name: "wildcard ipv6 maps to loopback", host: "::", port: 9292, want: "http://127.0.0.1:9292/healthz"},
		{name: "bracketed wildcard ipv6 maps to loopback", host: "[::]", port: 9393, want: "http://127.0.0.1:9393/healthz"},
		{name: "explicit ipv6 loopback", host: "::1", port: 9494, want: "http://[::1]:9494/healthz"},
		{name: "explicit hostname", host: "localhost", port: 9595, want: "http://localhost:9595/healthz"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := buildHealthcheckURL(tc.host, tc.port)
			if got != tc.want {
				t.Errorf("buildHealthcheckURL(%q, %d) = %q, want %q", tc.host, tc.port, got, tc.want)
			}
		})
	}
}

func TestRunHealthcheck_ConfigFlag(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name       string
		statusCode int
		wantErr    bool
	}{
		{
			name:       "healthy_200_ok",
			statusCode: http.StatusOK,
		},
		{
			name:       "unhealthy_503_unavailable",
			statusCode: http.StatusServiceUnavailable,
			wantErr:    true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != healthcheckPath {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.WriteHeader(tc.statusCode)
			}))
			srv.Start()

			u, err := url.Parse(srv.URL)
			if err != nil {
				t.Fatalf("parse test server url: %v", err)
			}
			host, portStr, err := net.SplitHostPort(u.Host)
			if err != nil {
				t.Fatalf("split host port: %v", err)
			}

			cfgPath := filepath.Join(t.TempDir(), "lateledger-synth.yaml")
			cfgYAML := "server:\n  host: " + host + "\n  metrics_port: " + portStr + "\n"
			if writeErr := os.WriteFile(cfgPath, []byte(cfgYAML), testFileModePrivate); writeErr != nil {
				t.Fatalf("write temp config: %v", writeErr)
			}

			err = RunCLI(t.Context(), []string{"healthcheck", "-c", cfgPath})
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected error for non-200 healthcheck status, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("RunCLI healthcheck -c failed: %v", err)
			}
		})
	}
}

func TestRun_InitFailureCleansUpListeners(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, wantErr                    string
		telemetryConflict, pprofConflict bool
	}{
		{
			name:              "telemetry_bind_conflict_releases_grpc_listener",
			wantErr:           "failed to initialize telemetry server",
			telemetryConflict: true,
		},
		{
			name:          "pprof_bind_conflict_releases_grpc_listener",
			wantErr:       "failed to initialize pprof server",
			pprofConflict: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			grpcPort := freeTCPPort(t, testLoopbackEphemeral)
			grpcAddr := net.JoinHostPort(testLoopbackHost, strconv.Itoa(grpcPort))

			cfg := newTestServerConfig(t, testSynthDBPort)
			cfg.Mode = config.ModeIngest
			cfg.Server.Host = testLoopbackHost
			cfg.Server.GRPCPort = grpcPort
			cfg.Database.MinConns = 0

			var metricsAddr string
			if tc.telemetryConflict {
				occupiedMetrics, err := new(net.ListenConfig).Listen(t.Context(), testNetworkTCP, testLoopbackEphemeral)
				if err != nil {
					t.Fatalf("failed to bind conflicting telemetry port: %v", err)
				}
				t.Cleanup(func() { _ = occupiedMetrics.Close() })
				_, portStr, err := net.SplitHostPort(occupiedMetrics.Addr().String())
				if err != nil {
					t.Fatalf("failed to parse conflicting telemetry address: %v", err)
				}
				port, err := strconv.Atoi(portStr)
				if err != nil {
					t.Fatalf("failed to parse conflicting telemetry port: %v", err)
				}
				cfg.Server.MetricsPort = port
			} else {
				metricsPort := freeTCPPort(t, testLoopbackEphemeral)
				metricsAddr = net.JoinHostPort(testLoopbackHost, strconv.Itoa(metricsPort))
				cfg.Server.MetricsPort = metricsPort
			}

			if tc.pprofConflict {
				occupiedPprof, err := new(net.ListenConfig).Listen(t.Context(), testNetworkTCP, testLoopbackEphemeral)
				if err != nil {
					t.Fatalf("failed to bind conflicting pprof port: %v", err)
				}
				t.Cleanup(func() { _ = occupiedPprof.Close() })
				cfg.Telemetry.PprofEnabled = true
				cfg.Telemetry.PprofAddr = occupiedPprof.Addr().String()
			}

			runErr := Run(t.Context(), cfg)
			if runErr == nil {
				t.Fatalf("expected Run to fail with %q, got nil", tc.wantErr)
			}
			if !strings.Contains(runErr.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got: %v", tc.wantErr, runErr)
			}

			reboundGRPC, err := new(net.ListenConfig).Listen(t.Context(), testNetworkTCP, grpcAddr)
			if err != nil {
				t.Fatalf("expected gRPC listener %s to be released on init failure: %v", grpcAddr, err)
			}
			_ = reboundGRPC.Close()

			if metricsAddr != "" {
				reboundMetrics, metricsErr := new(net.ListenConfig).Listen(t.Context(), testNetworkTCP, metricsAddr)
				if metricsErr != nil {
					t.Fatalf("expected telemetry metrics listener %s to be released on init failure: %v", metricsAddr, metricsErr)
				}
				_ = reboundMetrics.Close()
			}
		})
	}
}

func TestServerAdapters_DelegateErrors(t *testing.T) {
	t.Parallel()

	rdb := redis.NewClient(new(redis.Options{Addr: testRedisAddr}))
	t.Cleanup(func() { _ = rdb.Close() })
	cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{})
	adm := quotaAdmitterAdapter{engine: admission.NewEngine(rdb, nil, cb, admission.EngineConfig{})}

	res, err := adm.AdmitEvent(t.Context(), uuid.Nil(), "acct", "meter", 0)
	if err == nil && (res == nil || res.Admitted) {
		t.Fatalf("expected AdmitEvent rejection or error for zero delta, got %+v", res)
	}
	if refundErr := adm.RefundQuota(t.Context(), uuid.Nil(), "acct", "meter", 0, false); refundErr != nil {
		t.Fatalf("expected RefundQuota no-op for zero delta, got %v", refundErr)
	}

	pCfg := kafka.DefaultProducerConfig()
	pCfg.Brokers = []string{testKafkaBroker}
	fp, err := kafka.NewFranzProducer(pCfg, kafka.NewJSONCodec())
	if err != nil {
		t.Fatalf("NewFranzProducer failed: %v", err)
	}
	t.Cleanup(func() { _ = fp.Close() })
	prod := usageEventProducerAdapter{producer: fp}

	if pErr := prod.ProduceUsageEvent(t.Context(), nil); pErr == nil {
		t.Fatal("expected ProduceUsageEvent error for nil event")
	}
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if fErr := prod.Flush(canceledCtx); fErr == nil {
		t.Fatal("expected Flush error on canceled context")
	}

	pgCfg, parseErr := pgxpool.ParseConfig(fmt.Sprintf("postgres://user:pass@127.0.0.1:%d/db?sslmode=disable", testUnreachablePort1))
	if parseErr != nil {
		t.Fatalf("ParseConfig failed: %v", parseErr)
	}
	pool, poolErr := pgxpool.NewWithConfig(t.Context(), pgCfg)
	if poolErr != nil {
		t.Fatalf("NewWithConfig failed: %v", poolErr)
	}
	t.Cleanup(pool.Close)
	repo := postgres.NewRepository(pool)

	aw := newActiveWindowReaderAdapter(repo)
	if _, awErr := aw.GetActiveWindow(canceledCtx, uuid.New(), "tokens", time.Now().UTC()); awErr == nil {
		t.Fatal("expected GetActiveWindow error on canceled context")
	}

	idem := newIdempotencyCoordinatorAdapter(admission.NewEngine(rdb, repo, cb, admission.EngineConfig{}))
	if _, claimErr := idem.ClaimIdempotency(canceledCtx, uuid.New(), "acct", "tokens", "idem-1", "fp-1", time.Minute); claimErr == nil {
		t.Fatal("expected ClaimIdempotency error on canceled context")
	}
	if finErr := idem.FinalizeIdempotency(canceledCtx, uuid.New(), "idem-1", "nonce-1", grpcservice.IdempotencyRecord{State: "finalized", Remaining: 10, Epoch: 1}, time.Minute); finErr == nil {
		t.Fatal("expected FinalizeIdempotency error on canceled context")
	}
	if relErr := idem.ReleaseIdempotency(canceledCtx, uuid.New(), "idem-1", "nonce-1"); relErr == nil {
		t.Fatal("expected ReleaseIdempotency error on canceled context")
	}
	if _, repErr := idem.LookupDurableReplay(canceledCtx, uuid.New(), "acct", "tokens", "idem-1", "fp-1"); repErr == nil {
		t.Fatal("expected LookupDurableReplay error on canceled context")
	}

	adminCfg := kafka.DefaultAdminConfig()
	adminCfg.Brokers = []string{testKafkaBroker}
	lagChecker, lcErr := kafka.NewAdminLagChecker(adminCfg, zap.NewNop())
	if lcErr != nil {
		t.Fatalf("NewAdminLagChecker failed: %v", lcErr)
	}
	t.Cleanup(func() { _ = lagChecker.Close() })
	lcAdapter := newLagCheckerAdapter(lagChecker)
	if _, lagErr := lcAdapter.GetConsumerLag(canceledCtx); lagErr == nil {
		t.Fatal("expected GetConsumerLag error on canceled context")
	}

	closerDaemon, dErr := closer.NewDaemon(closer.DefaultConfig(), repo, lcAdapter, zap.NewNop())
	if dErr != nil {
		t.Fatalf("closer.NewDaemon failed: %v", dErr)
	}
	wcFallback := newWindowCloserAdapter(repo, nil, closer.DefaultConfig())
	if _, cErr := wcFallback.CloseWindow(canceledCtx, uuid.New(), "win-1"); cErr == nil {
		t.Fatal("expected fallback CloseWindow error on canceled context")
	}
	if _, sErr := wcFallback.GetWindowSeal(canceledCtx, uuid.New(), "win-1"); sErr == nil {
		t.Fatal("expected GetWindowSeal error on canceled context")
	}
	wcDaemon := newWindowCloserAdapter(repo, closerDaemon, closer.DefaultConfig())
	if _, cErr := wcDaemon.CloseWindow(canceledCtx, uuid.New(), "win-1"); cErr == nil {
		t.Fatal("expected daemon CloseWindow error on canceled context")
	}

	topUpper := newQuotaTopUpperAdapter(repo)
	if _, _, topErr := topUpper.TopUpQuota(canceledCtx, uuid.New(), "acct", "tokens", 100); topErr == nil {
		t.Fatal("expected TopUpQuota error on canceled context")
	}

	balReader := newBalanceReaderAdapter(repo, nil, nil)
	if _, balErr := balReader.GetAccountBalance(canceledCtx, uuid.New(), "acct", "tokens"); balErr == nil {
		t.Fatal("expected GetAccountBalance error on canceled context")
	}

	nilRepoReader := newBalanceReaderAdapter(nil, nil, nil)
	if _, nilRepoErr := nilRepoReader.GetAccountBalance(t.Context(), uuid.New(), "acct", "tokens"); nilRepoErr == nil {
		t.Fatal("expected GetAccountBalance error when postgres repo is nil")
	}

	statusTests := [...]struct {
		in   admission.IdempotencyClaimStatus
		want grpcservice.IdempotencyStatus
	}{
		{in: admission.IdempotencyClaimed, want: grpcservice.IdempotencyClaimed},
		{in: admission.IdempotencyInProgress, want: grpcservice.IdempotencyInProgress},
		{in: admission.IdempotencyFinalized, want: grpcservice.IdempotencyFinalized},
		{in: admission.IdempotencyConflict, want: grpcservice.IdempotencyConflict},
		{in: 99, want: 0},
	}
	for _, st := range statusTests {
		if got := mapIdempotencyStatus(st.in); got != st.want {
			t.Fatalf("mapIdempotencyStatus(%d) = %d, want %d", st.in, got, st.want)
		}
	}
	sampleRec := admission.IdempotencyRecord{State: "finalized", Fingerprint: "fp", Nonce: "n", EventID: "e", Remaining: 5, Epoch: 2, Degraded: true, WALPersisted: true}
	if rt := toAdmissionIdempotencyRecord(toGRPCIdempotencyRecord(sampleRec)); rt != sampleRec {
		t.Fatalf("idempotency record round-trip mismatch: got %+v, want %+v", rt, sampleRec)
	}
}

func TestBuildGRPCServerConfig_AuthAndTLS(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	staticParts := [...]string{tenantID.String(), "tok-synth-001"}
	staticPair := strings.Join(staticParts[:], ":")
	hmacParts := [...]string{"hmac", "synth", "secret"}
	hmacSecret := strings.Join(hmacParts[:], "-")

	tests := [...]struct {
		mutate   func(c *config.Config)
		name     string
		wantAuth bool
	}{
		{
			name:     "plaintext_without_auth",
			mutate:   func(c *config.Config) { c.Server.TLS.InsecureDevPlaintext = true },
			wantAuth: false,
		},
		{
			name:     "hmac_only",
			mutate:   func(c *config.Config) { c.Server.Auth.HMACSecret = hmacSecret; c.Server.ReflectionEnabled = true },
			wantAuth: true,
		},
		{
			name:     "mtls_only",
			mutate:   func(c *config.Config) { c.Server.TLS.RequireClientCert = true },
			wantAuth: true,
		},
		{
			name: "multi_auth_hmac_mtls_static",
			mutate: func(c *config.Config) {
				c.Server.Auth.HMACSecret = hmacSecret
				c.Server.Auth.StaticToken = staticPair
				c.Server.TLS.RequireClientCert = true
			},
			wantAuth: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := newTestServerConfig(t, testSynthDBPort)
			cfg.Server.TLS.InsecureDevPlaintext = false
			tc.mutate(cfg)
			closerH := grpcservice.NewCloserHandler(nil)
			quotaH := grpcservice.NewQuotaHandler(nil, nil)
			queryH := grpcservice.NewQueryHandler(nil)
			got := buildGRPCServerConfig(cfg, "127.0.0.1:8443", closerH, quotaH, queryH)
			if got.ListenAddr != "127.0.0.1:8443" {
				t.Fatalf("ListenAddr = %q, want 127.0.0.1:8443", got.ListenAddr)
			}
			if (got.Authenticator != nil) != tc.wantAuth {
				t.Fatalf("Authenticator present = %v, want %v", got.Authenticator != nil, tc.wantAuth)
			}
			if got.ReflectionEnabled != cfg.Server.ReflectionEnabled {
				t.Fatalf("ReflectionEnabled = %v, want %v", got.ReflectionEnabled, cfg.Server.ReflectionEnabled)
			}
			if got.Closer == nil || got.Quota == nil || got.Query == nil {
				t.Fatalf("expected Closer, Quota, Query handlers wired, got %v %v %v", got.Closer != nil, got.Quota != nil, got.Query != nil)
			}
		})
	}
}

func TestRun_ModeIsolationAndOTLPFailFast(t *testing.T) {
	t.Parallel()

	t.Run("consumer_mode_skips_redis_and_grpc_bind", func(t *testing.T) {
		t.Parallel()

		occupiedGRPC, err := new(net.ListenConfig).Listen(t.Context(), testNetworkTCP, testLoopbackEphemeral)
		if err != nil {
			t.Fatalf("bind occupied gRPC port: %v", err)
		}
		t.Cleanup(func() { _ = occupiedGRPC.Close() })
		_, portStr, err := net.SplitHostPort(occupiedGRPC.Addr().String())
		if err != nil {
			t.Fatalf("split occupied gRPC port: %v", err)
		}
		grpcPort, err := strconv.Atoi(portStr)
		if err != nil {
			t.Fatalf("parse occupied gRPC port: %v", err)
		}

		cfg := newTestServerConfig(t, testUnreachablePort1)
		cfg.Mode = config.ModeConsumer
		cfg.Redis.Addr = ""
		cfg.Database.MinConns = 0
		cfg.Server.GRPCPort = grpcPort
		cfg.Server.MetricsPort = freeTCPPort(t, testLoopbackEphemeral)

		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Millisecond)
		defer cancel()

		runErr := Run(ctx, cfg)
		if runErr != nil && !strings.Contains(runErr.Error(), "context") {
			t.Fatalf("ModeConsumer Run failed unexpectedly (bound gRPC or required Redis?): %v", runErr)
		}
	})

	t.Run("invalid_otlp_endpoint_fails_fast", func(t *testing.T) {
		t.Parallel()

		cfg := newTestServerConfig(t, testSynthDBPort)
		cfg.Telemetry.OTLPEndpoint = "://invalid-otlp-endpoint"
		ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
		defer cancel()
		err := Run(ctx, cfg)
		if err == nil || !strings.Contains(err.Error(), "tracer") {
			t.Fatalf("expected fail-fast tracer error, got: %v", err)
		}
	})

	t.Run("graceful_drain_gives_post_grpc_phases_fresh_context", func(t *testing.T) {
		t.Parallel()

		expiredCtx, cancel := context.WithCancel(t.Context())
		cancel()

		workerCtx, workerCancel := context.WithCancel(t.Context())
		var tracerCtxAlive bool
		st := new(runtimeState{
			logger: zap.NewNop(),
			stopTracer: func(pCtx context.Context) {
				tracerCtxAlive = pCtx.Err() == nil
			},
		})
		cfg := newTestServerConfig(t, testSynthDBPort)
		cfg.Server.ShutdownTimeout = 200 * time.Millisecond

		executeGracefulDrain(expiredCtx, cfg, st, workerCancel)
		if workerCtx.Err() == nil {
			t.Fatal("expected executeGracefulDrain to cancel workerCtx after drain")
		}
		if !tracerCtxAlive {
			t.Fatal("expected stopTracer to receive fresh non-canceled context after parent ctx expiration")
		}
	})
}

func startFakeRedisHashServer(t *testing.T, fields map[string]string) string {
	t.Helper()

	lis, err := new(net.ListenConfig).Listen(t.Context(), testNetworkTCP, testLoopbackEphemeral)
	if err != nil {
		t.Fatalf("listen fake redis: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	go func() {
		for {
			conn, accErr := lis.Accept()
			if accErr != nil {
				return
			}
			go serveFakeRedisConn(conn, fields)
		}
	}()

	return lis.Addr().String()
}

func serveFakeRedisConn(conn net.Conn, fields map[string]string) {
	defer func() { _ = conn.Close() }()
	br := bufio.NewReader(conn)
	for {
		line, err := br.ReadString('\n')
		if err != nil || len(line) == 0 {
			return
		}
		if line[0] != '*' {
			continue
		}
		argCount, convErr := strconv.Atoi(strings.TrimSpace(line[1:]))
		if convErr != nil || argCount <= 0 {
			return
		}
		args := make([]string, 0, argCount)
		for range argCount {
			lenLine, lenErr := br.ReadString('\n')
			if lenErr != nil || len(lenLine) == 0 || lenLine[0] != '$' {
				return
			}
			bulkLen, bErr := strconv.Atoi(strings.TrimSpace(lenLine[1:]))
			if bErr != nil || bulkLen < 0 {
				return
			}
			buf := make([]byte, bulkLen+2)
			if _, rErr := io.ReadFull(br, buf); rErr != nil {
				return
			}
			args = append(args, string(buf[:bulkLen]))
		}
		cmd := strings.ToUpper(args[0])
		switch cmd {
		case "HELLO":
			_, _ = io.WriteString(conn, "-ERR unknown command HELLO\r\n")
		case "HGETALL":
			var resp strings.Builder
			_, _ = fmt.Fprintf(&resp, "*%d\r\n", len(fields)*2)
			for k, v := range fields {
				_, _ = fmt.Fprintf(&resp, "$%d\r\n%s\r\n$%d\r\n%s\r\n", len(k), k, len(v), v)
			}
			_, _ = io.WriteString(conn, resp.String())
		default:
			_, _ = io.WriteString(conn, "+PONG\r\n")
		}
	}
}

func TestBalanceReaderAdapter_RedisHotCacheAndFallback(t *testing.T) {
	t.Parallel()

	fakeAddr := startFakeRedisHashServer(t, map[string]string{
		"balance":       "777",
		"epoch":         "9",
		"allow_overage": "0",
		"overage_limit": "0",
	})
	rdb := redis.NewClient(new(redis.Options{
		Addr:                  fakeAddr,
		DisableIdentity:       true,
		Protocol:              2,
		ContextTimeoutEnabled: true,
	}))
	t.Cleanup(func() { _ = rdb.Close() })

	pgCfg, parseErr := pgxpool.ParseConfig(testPostgresDSN(testUnreachablePort1))
	if parseErr != nil {
		t.Fatalf("ParseConfig: %v", parseErr)
	}
	pool, poolErr := pgxpool.NewWithConfig(t.Context(), pgCfg)
	if poolErr != nil {
		t.Fatalf("NewWithConfig: %v", poolErr)
	}
	t.Cleanup(pool.Close)
	repo := postgres.NewRepository(pool)

	cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{FailureThreshold: 1})
	adapter := newBalanceReaderAdapter(repo, rdb, cb)

	tenantID := uuid.New()
	view, err := adapter.GetAccountBalance(t.Context(), tenantID, "acct-hot", "tokens")
	if err != nil {
		t.Fatalf("expected Redis hot-cache hit, got error: %v", err)
	}
	if view == nil || view.Source != balanceSourceRedisHotCache || view.RemainingAmount != 777 || view.AdmissionEpoch != 9 {
		t.Fatalf("unexpected hot-cache AccountBalanceView: %+v", view)
	}

	ctxFast, cancelFast := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancelFast()
	if _, allMetersErr := adapter.GetAccountBalance(ctxFast, tenantID, "acct-hot", ""); allMetersErr == nil {
		t.Fatal("expected PG fallback (and unreachable dial error) when meterID is empty")
	}

	cb.RecordFailure()
	ctxOpen, cancelOpen := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancelOpen()
	if _, openErr := adapter.GetAccountBalance(ctxOpen, tenantID, "acct-hot", "tokens"); openErr == nil {
		t.Fatal("expected PG fallback when circuit breaker is OPEN")
	}
}

func TestReadyz_BreakerOpenRemainsOpenPastResetTimeout(t *testing.T) {
	t.Parallel()

	now := time.Unix(1_700_000_000, 0).UTC()
	cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
		FailureThreshold: 1,
		ResetTimeout:     10 * time.Millisecond,
		NowFunc:          func() time.Time { return now },
	})
	cb.RecordFailure()
	if got := cb.PeekState(); got != admission.StateOpen {
		t.Fatalf("expected StateOpen after failure, got %v", got)
	}

	now = now.Add(time.Hour)
	rdb := redis.NewClient(new(redis.Options{Addr: testRedisAddr}))
	t.Cleanup(func() { _ = rdb.Close() })

	checkers := buildHealthCheckers(new(runtimeState{
		rdb: rdb,
		cb:  cb,
	}))
	var redisChk telemetry.HealthChecker
	for _, c := range checkers {
		if c.Name() == telemetry.ResourceRedis {
			redisChk = c
			break
		}
	}
	if redisChk == nil {
		t.Fatal("expected Redis health checker when rdb and cb are set")
	}
	if checkErr := redisChk.Check(t.Context()); checkErr != nil {
		t.Fatalf("expected OPEN breaker /readyz check to return nil, got %v", checkErr)
	}
	if got := cb.PeekState(); got != admission.StateOpen {
		t.Fatalf("F-CON-007 violation: /readyz transitioned OPEN breaker to %v", got)
	}
}

type fakeBalanceStore struct {
	qb                   *domain.QuotaBalance
	bw                   *domain.BillingWindow
	gotActiveWindowMeter string
	epoch                int64
}

func (f *fakeBalanceStore) GetAccountBalance(_ context.Context, _ uuid.UUID, _, _ string) (*domain.QuotaBalance, int64, error) {
	return f.qb, f.epoch, nil
}

func (f *fakeBalanceStore) GetActiveWindow(_ context.Context, _ uuid.UUID, meterID string, _ time.Time) (*domain.BillingWindow, error) {
	f.gotActiveWindowMeter = meterID
	return f.bw, nil
}

func TestBalanceReaderAdapter_EmptyMeterResolvesActiveWindow(t *testing.T) {
	t.Parallel()

	store := new(fakeBalanceStore{
		qb: new(domain.QuotaBalance{
			AccountID:       "acct-synth-01",
			MeterID:         "resolved-meter-01",
			AllocatedAmount: 1000,
			ConsumedAmount:  250,
			RemainingAmount: 750,
			Version:         3,
		}),
		bw:    new(domain.BillingWindow{WindowID: "win-resolved-01"}),
		epoch: 5,
	})

	adapter := newBalanceReaderAdapter(store, nil, nil)
	view, err := adapter.GetAccountBalance(t.Context(), uuid.New(), "acct-synth-01", "")
	if err != nil {
		t.Fatalf("GetAccountBalance unexpected error: %v", err)
	}
	if store.gotActiveWindowMeter != "resolved-meter-01" {
		t.Fatalf("GetActiveWindow received meterID = %q, want resolved-meter-01", store.gotActiveWindowMeter)
	}
	if view == nil || view.ActiveWindowID != "win-resolved-01" || view.Source != balanceSourcePostgresAuthoritative || view.MeterID != "resolved-meter-01" {
		t.Fatalf("unexpected AccountBalanceView: %+v", view)
	}
}
