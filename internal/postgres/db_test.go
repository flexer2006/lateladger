package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/trace"

	"github.com/flexer2006/lateledger/internal/config"
	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
)

const (
	synthUser      = "synth-user"
	synthUserAlt   = "synth-user-alt"
	synthPass      = "synth-pass"
	synthSecretA   = "synth-secret-token-01"
	synthSecretB   = "synth-secret-token-02"
	synthHost      = "192.0.2.1"
	synthHostAlt   = "192.0.2.2"
	synthBadPort   = "notaport"
	synthDB        = "synth-db"
	synthDBAlt     = "synth-db-alt"
	synthSSLMode   = "require"
	synthPort      = 5432
	synthIdemKey   = "synth-idem-key-01"
	synthAccountID = "synth-account-01"
	synthMeterID   = "synth-meter-01"
	synthWindowID  = "synth-window-01"
	synthErrPrefix = "connect"
)

func assertDefaultPoolConfig(
	t *testing.T,
	maxConns, minConns int32,
	maxLifetime, maxLifetimeJitter, maxIdle, healthCheck, pingTimeout time.Duration,
) {
	t.Helper()
	if maxConns != postgres.DefaultMaxConns {
		t.Errorf("expected MaxConns %d, got %d", postgres.DefaultMaxConns, maxConns)
	}
	if minConns != postgres.DefaultMinConns {
		t.Errorf("expected MinConns %d, got %d", postgres.DefaultMinConns, minConns)
	}
	if maxLifetime != postgres.DefaultMaxConnLifetime {
		t.Errorf("expected MaxConnLifetime %v, got %v", postgres.DefaultMaxConnLifetime, maxLifetime)
	}
	if maxLifetimeJitter != postgres.DefaultMaxConnLifetimeJitter {
		t.Errorf("expected MaxConnLifetimeJitter %v, got %v", postgres.DefaultMaxConnLifetimeJitter, maxLifetimeJitter)
	}
	if maxIdle != postgres.DefaultMaxConnIdleTime {
		t.Errorf("expected MaxConnIdleTime %v, got %v", postgres.DefaultMaxConnIdleTime, maxIdle)
	}
	if healthCheck != postgres.DefaultHealthCheckPeriod {
		t.Errorf("expected HealthCheckPeriod %v, got %v", postgres.DefaultHealthCheckPeriod, healthCheck)
	}
	if pingTimeout != postgres.DefaultPingTimeout {
		t.Errorf("expected PingTimeout %v, got %v", postgres.DefaultPingTimeout, pingTimeout)
	}
}

func TestConfig_DefaultConfig(t *testing.T) {
	t.Parallel()

	cfg := postgres.DefaultConfig()
	if cfg.Host != postgres.DefaultHost {
		t.Errorf("expected Host %q, got %q", postgres.DefaultHost, cfg.Host)
	}
	if cfg.Port != postgres.DefaultPort {
		t.Errorf("expected Port %d, got %d", postgres.DefaultPort, cfg.Port)
	}
	if cfg.User != postgres.DefaultUser {
		t.Errorf("expected User %q, got %q", postgres.DefaultUser, cfg.User)
	}
	if cfg.Database != postgres.DefaultDatabase {
		t.Errorf("expected Database %q, got %q", postgres.DefaultDatabase, cfg.Database)
	}
	if cfg.SSLMode != postgres.DefaultSSLMode {
		t.Errorf("expected SSLMode %q, got %q", postgres.DefaultSSLMode, cfg.SSLMode)
	}
	if cfg.Password != "" {
		t.Errorf("expected empty default Password (zero hardcoded credentials), got non-empty")
	}
	assertDefaultPoolConfig(
		t,
		cfg.MaxConns,
		cfg.MinConns,
		cfg.MaxConnLifetime,
		cfg.MaxConnLifetimeJitter,
		cfg.MaxConnIdleTime,
		cfg.HealthCheckPeriod,
		cfg.PingTimeout,
	)
}

func TestConfig_DSN(t *testing.T) {
	t.Parallel()

	synthCfg := postgres.Config{
		Host:     synthHost,
		Port:     synthPort,
		User:     synthUser,
		Password: synthPass,
		Database: synthDB,
		SSLMode:  synthSSLMode,
	}
	wantSynthDSN := fmt.Sprintf("postgres://%s:%s@%s/%s?sslmode=%s",
		synthUser, synthPass, net.JoinHostPort(synthHost, strconv.Itoa(synthPort)), synthDB, synthSSLMode)
	if got := synthCfg.DSN(); got != wantSynthDSN {
		t.Errorf("synthetic DSN mismatch: expected %q, got %q", wantSynthDSN, got)
	}

	defCfg := postgres.DefaultConfig()
	wantDefDSN := fmt.Sprintf("postgres://%s:%s@%s/%s?sslmode=%s",
		defCfg.User, defCfg.Password, net.JoinHostPort(defCfg.Host, strconv.Itoa(defCfg.Port)), defCfg.Database, defCfg.SSLMode)
	if got := defCfg.DSN(); got != wantDefDSN {
		t.Errorf("default DSN mismatch: expected %q, got %q", wantDefDSN, got)
	}

	specialCfg := postgres.Config{
		Host:     synthHost,
		Port:     synthPort,
		User:     "user@domain",
		Password: "p@ss:word/1%",
		Database: synthDB,
		SSLMode:  synthSSLMode,
	}
	if got := specialCfg.DSN(); !strings.Contains(got, "user%40domain:p%40ss%3Aword%2F1%25@") {
		t.Errorf("expected URL-encoded credentials in DSN, got %q", got)
	}
}

func TestConfig_InvalidDSN(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		run  func(*testing.T)
		name string
	}{
		{
			name: "run_migrations_nil_config",
			run: func(t *testing.T) {
				t.Helper()
				if err := postgres.RunMigrationsFromConfig(t.Context(), nil); err == nil {
					t.Fatal("expected error for nil config, got nil")
				}
			},
		},
		{
			name: "run_migrations_malformed_dsn_redacts_secret",
			run: func(t *testing.T) {
				t.Helper()
				migCfg := new(config.Config{
					Database: config.DatabaseConfig{
						MigrationURL: "postgres://" + synthUser + ":" + synthSecretA + "%zz@" + synthHost + ":" + synthBadPort + "/" + synthDB,
					},
				})
				migErr := postgres.RunMigrationsFromConfig(t.Context(), migCfg)
				if migErr == nil {
					t.Fatal("expected error for malformed migration DSN, got nil")
				}
				if strings.Contains(migErr.Error(), synthSecretA) {
					t.Fatalf("plaintext secret leaked in RunMigrationsFromConfig error: %v", migErr)
				}
			},
		},
		{
			name: "sanitize_conn_error_redacts_secret",
			run: func(t *testing.T) {
				t.Helper()
				sanitizedErr := postgres.SanitizeConnError(synthErrPrefix, os.ErrPermission, synthSecretA)
				if strings.Contains(sanitizedErr.Error(), synthSecretA) {
					t.Fatalf("plaintext secret leaked in SanitizeConnError: %v", sanitizedErr)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.run(t)
		})
	}
}

func TestSanitizeConnError_URICredentialScrubbing(t *testing.T) {
	t.Parallel()

	if got := postgres.SanitizeConnError(synthErrPrefix, nil, synthSecretA); got != nil {
		t.Fatalf("expected nil error for nil input, got %v", got)
	}

	tests := [...]struct {
		name, errText, want string
		secrets, forbid     []string
	}{
		{
			name:    "single_postgres_uri",
			errText: "dial postgres://" + synthUser + ":" + synthSecretA + "@" + synthHost + ":5432/" + synthDB + " failed",
			want:    synthErrPrefix + ": dial postgres://" + synthUser + ":[REDACTED]@" + synthHost + ":5432/" + synthDB + " failed",
			forbid:  []string{synthSecretA},
		},
		{
			name:    "single_postgresql_uri",
			errText: "dial postgresql://" + synthUser + ":" + synthSecretA + "@" + synthHost + ":5432/" + synthDB + " failed",
			want:    synthErrPrefix + ": dial postgresql://" + synthUser + ":[REDACTED]@" + synthHost + ":5432/" + synthDB + " failed",
			forbid:  []string{synthSecretA},
		},
		{
			name:    "unauthenticated_uri_before_credentialed_uri",
			errText: "primary postgres://" + synthHost + ":5432/" + synthDB + " failed; fallback postgres://" + synthUser + ":" + synthSecretA + "@" + synthHostAlt + ":5432/" + synthDBAlt + " failed",
			want:    synthErrPrefix + ": primary postgres://" + synthHost + ":5432/" + synthDB + " failed; fallback postgres://" + synthUser + ":[REDACTED]@" + synthHostAlt + ":5432/" + synthDBAlt + " failed",
			forbid:  []string{synthSecretA},
		},
		{
			name:    "multiple_credentialed_uris",
			errText: "a postgres://" + synthUser + ":" + synthSecretA + "@" + synthHost + ":5432/" + synthDB + " b postgres://" + synthUserAlt + ":" + synthSecretB + "@" + synthHostAlt + ":5432/" + synthDBAlt + " c",
			want:    synthErrPrefix + ": a postgres://" + synthUser + ":[REDACTED]@" + synthHost + ":5432/" + synthDB + " b postgres://" + synthUserAlt + ":[REDACTED]@" + synthHostAlt + ":5432/" + synthDBAlt + " c",
			forbid:  []string{synthSecretA, synthSecretB},
		},
		{
			name:    "already_redacted_uri_before_unredacted_uri",
			errText: "first postgres://" + synthUser + ":[REDACTED]@" + synthHost + "/" + synthDB + " second postgres://" + synthUserAlt + ":" + synthSecretB + "@" + synthHostAlt + "/" + synthDBAlt,
			want:    synthErrPrefix + ": first postgres://" + synthUser + ":[REDACTED]@" + synthHost + "/" + synthDB + " second postgres://" + synthUserAlt + ":[REDACTED]@" + synthHostAlt + "/" + synthDBAlt,
			forbid:  []string{synthSecretB},
		},
		{
			name:    "mixed_postgresql_and_postgres_uris",
			errText: "p1 postgresql://" + synthUser + ":" + synthSecretA + "@" + synthHost + "/" + synthDB + " p2 postgres://" + synthUserAlt + ":" + synthSecretB + "@" + synthHostAlt + "/" + synthDBAlt,
			want:    synthErrPrefix + ": p1 postgresql://" + synthUser + ":[REDACTED]@" + synthHost + "/" + synthDB + " p2 postgres://" + synthUserAlt + ":[REDACTED]@" + synthHostAlt + "/" + synthDBAlt,
			forbid:  []string{synthSecretA, synthSecretB},
		},
		{
			name:    "password_with_at_and_colon_chars",
			errText: "dial postgres://" + synthUser + ":tok@a:b@" + synthHost + ":5432/" + synthDB + "?sslmode=" + synthSSLMode,
			want:    synthErrPrefix + ": dial postgres://" + synthUser + ":[REDACTED]@" + synthHost + ":5432/" + synthDB + "?sslmode=" + synthSSLMode,
			forbid:  []string{"tok@a:b"},
		},
		{
			name:    "query_string_without_path_containing_at",
			errText: "dial postgres://" + synthUser + ":" + synthSecretA + "@" + synthHost + ":5432?sslmode=" + synthSSLMode + "&tag=a@b",
			want:    synthErrPrefix + ": dial postgres://" + synthUser + ":[REDACTED]@" + synthHost + ":5432?sslmode=" + synthSSLMode + "&tag=a@b",
			forbid:  []string{synthSecretA},
		},
		{
			name:    "password_with_redacted_prefix_and_suffix",
			errText: "dial postgres://" + synthUser + ":[REDACTED]" + synthSecretA + "@" + synthHost + "/" + synthDB,
			want:    synthErrPrefix + ": dial postgres://" + synthUser + ":[REDACTED]@" + synthHost + "/" + synthDB,
			forbid:  []string{synthSecretA},
		},
		{
			name:    "explicit_secret_replacement",
			errText: "auth failure token=" + synthSecretA,
			want:    synthErrPrefix + ": auth failure token=[REDACTED]",
			secrets: []string{synthSecretA, ""},
			forbid:  []string{synthSecretA},
		},
		{
			name:    "plain_error_without_uri_unchanged",
			errText: "connection refused on " + synthHost,
			want:    synthErrPrefix + ": connection refused on " + synthHost,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := postgres.SanitizeConnError(synthErrPrefix, errors.New(tc.errText), tc.secrets...)
			if got == nil {
				t.Fatal("expected non-nil sanitized error")
			}
			if got.Error() != tc.want {
				t.Errorf("SanitizeConnError mismatch:\n got: %q\nwant: %q", got.Error(), tc.want)
			}
			for _, forbidden := range tc.forbid {
				if strings.Contains(got.Error(), forbidden) {
					t.Errorf("sanitized error leaked forbidden token %q: %q", forbidden, got.Error())
				}
			}
		})
	}
}

func TestContextHelpers(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		run  func(*testing.T)
		name string
	}{
		{
			name: "empty_context_tenant_id_unset",
			run: func(t *testing.T) {
				t.Helper()
				if id, ok := postgres.TenantIDFromContext(t.Context()); ok || id != uuid.Nil() {
					t.Errorf("expected false and uuid.Nil() for empty context, got ok=%v, id=%v", ok, id)
				}
			},
		},
		{
			name: "with_tenant_id_roundtrip",
			run: func(t *testing.T) {
				t.Helper()
				testID := uuid.New()
				ctxWithTenant := postgres.WithTenantID(t.Context(), testID)
				if id, ok := postgres.TenantIDFromContext(ctxWithTenant); !ok || id != testID {
					t.Errorf("expected ok=true and id=%v, got ok=%v, id=%v", testID, ok, id)
				}
			},
		},
		{
			name: "empty_context_idempotency_key_unset",
			run: func(t *testing.T) {
				t.Helper()
				if key, ok := postgres.IdempotencyKeyFromContext(t.Context()); ok || key != "" {
					t.Errorf("expected ok=false and empty key, got ok=%v, key=%q", ok, key)
				}
			},
		},
		{
			name: "with_empty_idempotency_key_is_noop",
			run: func(t *testing.T) {
				t.Helper()
				ctx := postgres.WithIdempotencyKey(t.Context(), "")
				if key, ok := postgres.IdempotencyKeyFromContext(ctx); ok || key != "" {
					t.Errorf("expected empty key to remain unset, got ok=%v, key=%q", ok, key)
				}
			},
		},
		{
			name: "with_idempotency_key_roundtrip",
			run: func(t *testing.T) {
				t.Helper()
				ctx := postgres.WithIdempotencyKey(t.Context(), synthIdemKey)
				if key, ok := postgres.IdempotencyKeyFromContext(ctx); !ok || key != synthIdemKey {
					t.Errorf("expected ok=true and key=%q, got ok=%v, key=%q", synthIdemKey, ok, key)
				}
			},
		},
		{
			name: "domain_idempotency_key_cross_package_roundtrip",
			run: func(t *testing.T) {
				t.Helper()
				dCtx := domain.WithIdempotencyKey(t.Context(), synthIdemKey)
				if key, ok := postgres.IdempotencyKeyFromContext(dCtx); !ok || key != synthIdemKey {
					t.Errorf("postgres.IdempotencyKeyFromContext(domain.WithIdempotencyKey) = (%q, %v), want (%q, true)", key, ok, synthIdemKey)
				}
				pCtx := postgres.WithIdempotencyKey(t.Context(), synthIdemKey)
				if key, ok := domain.IdempotencyKeyFromContext(pCtx); !ok || key != synthIdemKey {
					t.Errorf("domain.IdempotencyKeyFromContext(postgres.WithIdempotencyKey) = (%q, %v), want (%q, true)", key, ok, synthIdemKey)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.run(t)
		})
	}
}

func TestRepository_NilGuards(t *testing.T) {
	t.Parallel()

	var nilRepo *postgres.Repo
	if nilRepo.Pool() != nil {
		t.Fatal("expected nil Pool() on nil receiver")
	}

	repo := postgres.NewRepository(nil)
	if repo.Pool() != nil {
		t.Fatal("expected nil Pool() on nil-pool repository")
	}

	tenantID := uuid.New()
	now := time.Now().UTC()

	if err := repo.WithTenantTx(t.Context(), tenantID, nil); err == nil {
		t.Error("expected error from WithTenantTx with nil pool")
	}
	if _, err := repo.CloseWindowSerializable(t.Context(), tenantID, synthWindowID); err == nil {
		t.Error("expected error from CloseWindowSerializable with nil pool")
	}
	if _, err := repo.GetActiveTenants(t.Context()); err == nil {
		t.Error("expected error from GetActiveTenants with nil pool")
	}
	if _, err := repo.GetExpiredOpenWindows(t.Context(), now); err == nil {
		t.Error("expected error from GetExpiredOpenWindows with nil pool")
	}
	if _, err := repo.GetClosingWindows(t.Context(), now); err == nil {
		t.Error("expected error from GetClosingWindows with nil pool")
	}
	if res, err := repo.LookupIdempotencyReplay(t.Context(), tenantID, synthAccountID, synthMeterID, synthIdemKey); err != nil || res != nil {
		t.Errorf("expected (nil, nil) from LookupIdempotencyReplay on nil pool, got (%v, %v)", res, err)
	}
	if err := repo.CreateTenant(t.Context(), nil); err == nil {
		t.Error("expected error from CreateTenant with nil tenant")
	}
	if _, err := repo.InsertUsageEvent(t.Context(), nil, nil); err == nil {
		t.Error("expected error from InsertUsageEvent with nil event")
	}
	if err := repo.CreateBillingWindow(t.Context(), nil); err == nil {
		t.Error("expected error from CreateBillingWindow with nil window")
	}
	if _, err := repo.EnsureEffectiveOpenWindowTx(t.Context(), nil, nil, now); err == nil {
		t.Error("expected error from EnsureEffectiveOpenWindowTx with nil closed window")
	}
	if err := repo.RecordLateAdjustment(t.Context(), nil, nil); err == nil {
		t.Error("expected error from RecordLateAdjustment with nil adjustment")
	}
	if _, err := repo.BeginSerializableTx(t.Context()); err == nil {
		t.Error("expected error from BeginSerializableTx with nil pool")
	}
	if err := repo.WithTenantSerializableTx(t.Context(), tenantID, nil); err == nil {
		t.Error("expected error from WithTenantSerializableTx with nil pool")
	}
	if err := repo.BindTxSessionContext(t.Context(), nil, tenantID, ""); err == nil {
		t.Error("expected error from BindTxSessionContext with nil tx")
	}
	if err := postgres.MigrateAll(t.Context(), nil); err == nil {
		t.Error("expected error from MigrateAll with nil pool")
	}
	if _, err := repo.GetActiveWindow(t.Context(), tenantID, synthMeterID, now); err == nil {
		t.Error("expected error from GetActiveWindow with nil pool")
	}
	if _, err := repo.GetActiveWindowTx(t.Context(), nil, tenantID, synthMeterID, now); err == nil {
		t.Error("expected error from GetActiveWindowTx with nil tx")
	}
	if _, err := repo.ResolveWindowForEventTx(t.Context(), nil, tenantID, synthMeterID, now); err == nil {
		t.Error("expected error from ResolveWindowForEventTx with nil tx")
	}
	if _, err := repo.EnsureOpenWindowTx(t.Context(), nil, tenantID, synthMeterID, now, now.Add(time.Hour), now.Add(time.Hour), 900); err == nil {
		t.Error("expected error from EnsureOpenWindowTx with nil tx")
	}
	if _, err := repo.SettleCommittedReservationTx(t.Context(), nil, tenantID, synthAccountID, synthIdemKey); err == nil {
		t.Error("expected error from SettleCommittedReservationTx with nil tx")
	}
	if _, err := repo.LookupIdempotencyState(t.Context(), tenantID, synthAccountID, synthMeterID, synthIdemKey); err == nil {
		t.Error("expected error from LookupIdempotencyState with nil pool")
	}
	if _, _, err := repo.TopUpQuota(t.Context(), tenantID, synthAccountID, synthMeterID, 0); err == nil {
		t.Error("expected error from TopUpQuota with non-positive amount")
	}
	if _, _, err := repo.TopUpQuota(t.Context(), tenantID, synthAccountID, synthMeterID, 10); err == nil {
		t.Error("expected error from TopUpQuota with nil pool")
	}
	if _, _, err := repo.GetAccountBalance(t.Context(), tenantID, synthAccountID, synthMeterID); err == nil {
		t.Error("expected error from GetAccountBalance with nil pool")
	}
	if _, err := repo.ClaimPendingInvalidations(t.Context(), 10); err == nil {
		t.Error("expected error from ClaimPendingInvalidations with nil pool")
	}
	if err := repo.MarkInvalidationProcessed(t.Context(), tenantID, uuid.New()); err == nil {
		t.Error("expected error from MarkInvalidationProcessed with nil pool")
	}
	if err := repo.RecordInvalidationFailure(t.Context(), tenantID, uuid.New(), "err"); err == nil {
		t.Error("expected error from RecordInvalidationFailure with nil pool")
	}
	if _, err := repo.GetWindowSeal(t.Context(), tenantID, synthWindowID); err == nil {
		t.Error("expected error from GetWindowSeal with nil pool")
	}
	if _, err := repo.ListUsageEventsByRange(t.Context(), tenantID, now, now.Add(time.Hour), "", 10); err == nil {
		t.Error("expected error from ListUsageEventsByRange with nil pool")
	}
	if err := repo.UpdateConsumerInbox(t.Context(), nil, nil); err == nil {
		t.Error("expected error from UpdateConsumerInbox with nil inbox")
	}
	if err := repo.CreateTenantTx(t.Context(), nil, new(domain.Tenant{TenantID: tenantID})); err == nil {
		t.Error("expected error from CreateTenantTx with nil tx")
	}
	if _, err := repo.GetAccountTx(t.Context(), nil, tenantID, synthAccountID); err == nil {
		t.Error("expected error from GetAccountTx with nil tx")
	}
	if _, err := repo.GetMeterTx(t.Context(), nil, tenantID, synthMeterID); err == nil {
		t.Error("expected error from GetMeterTx with nil tx")
	}
	if _, err := repo.GetQuotaBalanceTx(t.Context(), nil, tenantID, synthAccountID, synthMeterID); err == nil {
		t.Error("expected error from GetQuotaBalanceTx with nil tx")
	}
	if err := repo.CreateBillingWindowTx(t.Context(), nil, new(domain.BillingWindow{TenantID: tenantID})); err == nil {
		t.Error("expected error from CreateBillingWindowTx with nil tx")
	}
	if _, err := repo.GetWindowByIDTx(t.Context(), nil, tenantID, synthWindowID); err == nil {
		t.Error("expected error from GetWindowByIDTx with nil tx")
	}
	if _, err := repo.GetWindowByIDForShareTx(t.Context(), nil, tenantID, synthWindowID); err == nil {
		t.Error("expected error from GetWindowByIDForShareTx with nil tx")
	}
}

func TestSQLStateHelpers(t *testing.T) {
	t.Parallel()

	pg40001 := new(pgconn.PgError{Code: postgres.SQLStateSerializationFailure})
	if !postgres.IsSerializationConflict(pg40001) {
		t.Error("expected IsSerializationConflict to detect SQLSTATE 40001")
	}
	if !postgres.IsSerializationConflict(postgres.ErrSerializationConflict) {
		t.Error("expected IsSerializationConflict to detect ErrSerializationConflict")
	}
	if postgres.IsSerializationConflict(nil) || postgres.IsSerializationConflict(errors.New("other")) {
		t.Error("unexpected IsSerializationConflict true on unrelated error")
	}

	pgClosed := new(pgconn.PgError{Code: postgres.SQLStateCheckViolation, Message: "ILLEGAL_MUTATION: closed"})
	if !postgres.IsWindowClosedError(pgClosed) {
		t.Error("expected IsWindowClosedError to detect check_violation ILLEGAL_MUTATION")
	}
	if !postgres.IsWindowClosedError(postgres.ErrWindowClosed) {
		t.Error("expected IsWindowClosedError to detect ErrWindowClosed")
	}
	if postgres.IsWindowClosedError(nil) || postgres.IsWindowClosedError(errors.New("other")) {
		t.Error("unexpected IsWindowClosedError true on unrelated error")
	}

	domErr, ok := errors.AsType[*domain.Error](postgres.ErrNotFound)
	if !ok || domErr == nil || domErr.Code != domain.CodeNotFound {
		t.Fatalf("expected postgres.ErrNotFound to carry domain.CodeNotFound, got ok=%v err=%v", ok, domErr)
	}
}

func TestAnnotateSQL_FARC014(t *testing.T) {
	t.Parallel()

	traceID, err := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	if err != nil {
		t.Fatalf("parse trace ID: %v", err)
	}
	spanID, err := trace.SpanIDFromHex("00f067aa0ba902b7")
	if err != nil {
		t.Fatalf("parse span ID: %v", err)
	}
	validSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})
	validCtx := trace.ContextWithSpanContext(t.Context(), validSC)

	const baseSQL = "SELECT 1"
	const wantTP = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

	tests := [...]struct {
		ctx  func() (string, string)
		name string
		want string
	}{
		{
			name: "valid_span_context_prepends_comment",
			ctx: func() (string, string) {
				return postgres.AnnotateSQL(validCtx, baseSQL), baseSQL
			},
			want: "/* traceparent='" + wantTP + "' */ " + baseSQL,
		},
		{
			name: "absent_span_context_omits_comment",
			ctx: func() (string, string) {
				return postgres.AnnotateSQL(t.Context(), baseSQL), baseSQL
			},
			want: baseSQL,
		},
		{
			name: "invalid_zero_span_context_omits_comment",
			ctx: func() (string, string) {
				invalidCtx := trace.ContextWithSpanContext(t.Context(), trace.SpanContext{})
				return postgres.AnnotateSQL(invalidCtx, baseSQL), baseSQL
			},
			want: baseSQL,
		},
		{
			name: "nil_context_omits_comment",
			ctx: func() (string, string) {
				var nilCtx context.Context
				return postgres.AnnotateSQL(nilCtx, baseSQL), baseSQL
			},
			want: baseSQL,
		},
		{
			name: "empty_query_returns_empty",
			ctx: func() (string, string) {
				return postgres.AnnotateSQL(validCtx, ""), ""
			},
			want: "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, _ := tc.ctx()
			if got != tc.want {
				t.Errorf("AnnotateSQL() = %q, want %q", got, tc.want)
			}
		})
	}
}
