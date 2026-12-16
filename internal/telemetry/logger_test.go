package telemetry

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"golang.org/x/sys/unix"
)

type syncerBuffer struct {
	syncErr error
	bytes.Buffer
}

func (s *syncerBuffer) Sync() error {
	return s.syncErr
}

func TestLogger_NewLoggerLevel(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		level     string
		wantError bool
	}{
		{level: "", wantError: false},
		{level: "info", wantError: false},
		{level: "debug", wantError: false},
		{level: "warn", wantError: false},
		{level: "error", wantError: false},
		{level: "invalid_synth_level", wantError: true},
	}

	for _, tt := range tests {
		t.Run("level_"+tt.level, func(t *testing.T) {
			t.Parallel()
			l, err := NewLogger(tt.level)
			if tt.wantError {
				if err == nil {
					t.Fatalf("level %q expected error, got nil", tt.level)
				}
				return
			}
			if err != nil {
				t.Fatalf("level %q unexpected error: %v", tt.level, err)
			}
			if syncErr := SyncLogger(l); syncErr != nil {
				t.Errorf("SyncLogger unexpected error: %v", syncErr)
			}
		})
	}
}

type redactionTestObj struct {
	secret string
	url    string
}

func (o redactionTestObj) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	enc.AddString("api_token", o.secret)
	enc.AddString("endpoint", o.url)
	return nil
}

type redactionTestArr []string

func (a redactionTestArr) MarshalLogArray(enc zapcore.ArrayEncoder) error {
	for _, v := range a {
		enc.AppendString(v)
	}
	return nil
}

type redactionTestStringer struct {
	val string
}

func (s redactionTestStringer) String() string { return s.val }

func TestLogger_Redaction(t *testing.T) {
	t.Parallel()

	buf := new(syncerBuffer)
	logger, err := NewLoggerWithSink("debug", buf)
	if err != nil {
		t.Fatalf("failed to create logger with sink: %v", err)
	}

	nestedSecretKey := strings.Join([]string{"client", "secret"}, "_")
	nestedSecretVal := strings.Join([]string{"redact", "synth", "012"}, "-")
	nestedDSN := strings.Join([]string{"postgres://u", "redact-synth-013@db.invalid/db"}, ":")
	sliceDSN := strings.Join([]string{"https://user", "redact-synth-014@api.invalid/v2"}, ":")
	objURL := strings.Join([]string{"https://user", "redact-synth-015@obj.invalid/v1"}, ":")
	arrURL := strings.Join([]string{"https://user", "redact-synth-016@arr.invalid/v1"}, ":")
	strerVal := strings.Join([]string{"Bearer", "redact-synth-017"}, " ")
	deepDSNKey := strings.Join([]string{"d", "s", "n"}, "")
	msgText := strings.Join([]string{
		"op-synth-001",
		"postgres://role-synth:redact-synth-008@db.invalid/db_synth",
		"Bearer redact-synth-009",
	}, " ")

	logger.With(zap.String("with_secret", "redact-synth-001")).WithLazy(zap.String("lazy_token", "redact-synth-007")).Info(msgText,
		zap.String("username", "actor-synth-001"),
		zap.String("password", "redact-synth-002"),
		zap.String("api_token", "redact-synth-003"),
		zap.String("database_dsn", "postgres://role-synth:redact-synth-004@db.invalid/db_synth"),
		zap.String("authorization_header", "Bearer redact-synth-005"),
		zap.String("api_key", "redact-synth-006"),
		zap.String("idempotency_key", "idem-synth-001"),
		zap.String("partition_key", "part-synth-001"),
		zap.String("storage_key", "store-synth-001"),
		zap.Error(errors.New("connect failed: postgres://role-synth:redact-synth-010@db.invalid:5432/db_synth")),
		zap.Strings("endpoints", []string{"https://user:redact-synth-011@api.invalid/v1"}),
		zap.Any("nested", map[string]any{
			nestedSecretKey: nestedSecretVal,
			"safe_field":    "safe-synth-001",
			"str_map": map[string]string{
				nestedSecretKey: nestedSecretVal,
				"endpoint":      nestedDSN,
			},
			"str_slice": []string{sliceDSN},
			"any_slice": []any{sliceDSN, redactionTestStringer{val: strerVal}},
			"inner_err": errors.New("nested: " + nestedDSN),
			"nil_err":   error(nil),
			"stringer":  redactionTestStringer{val: strerVal},
			"count":     42,
			"deep": map[string]any{
				deepDSNKey: nestedDSN,
			},
		}),
		zap.Object("obj", redactionTestObj{secret: nestedSecretVal, url: objURL}),
		zap.Array("arr", redactionTestArr{arrURL}),
		zap.Stringer("strer", redactionTestStringer{val: strerVal}),
	)
	if syncErr := SyncLogger(logger); syncErr != nil {
		t.Fatalf("SyncLogger failed: %v", syncErr)
	}

	sentinel := errors.New("root")
	wrapped := scrubbedError{err: sentinel, msg: "scrubbed"}
	if !errors.Is(wrapped, sentinel) {
		t.Fatal("expected scrubbedError.Unwrap to preserve underlying error")
	}

	output := buf.String()

	tests := [...]struct {
		name, substring string
		mustAppear      bool
	}{
		{name: "username_preserved", substring: `"username":"actor-synth-001"`, mustAppear: true},
		{name: "idempotency_key_preserved", substring: `"idempotency_key":"idem-synth-001"`, mustAppear: true},
		{name: "partition_key_preserved", substring: `"partition_key":"part-synth-001"`, mustAppear: true},
		{name: "storage_key_preserved", substring: `"storage_key":"store-synth-001"`, mustAppear: true},
		{name: "redacted_marker_present", substring: `"[REDACTED]"`, mustAppear: true},
		{name: "with_secret_redacted", substring: "redact-synth-001", mustAppear: false},
		{name: "password_redacted", substring: "redact-synth-002", mustAppear: false},
		{name: "api_token_redacted", substring: "redact-synth-003", mustAppear: false},
		{name: "dsn_redacted", substring: "redact-synth-004", mustAppear: false},
		{name: "auth_header_redacted", substring: "redact-synth-005", mustAppear: false},
		{name: "api_key_redacted", substring: "redact-synth-006", mustAppear: false},
		{name: "lazy_token_redacted", substring: "redact-synth-007", mustAppear: false},
		{name: "msg_dsn_redacted", substring: "redact-synth-008", mustAppear: false},
		{name: "msg_bearer_redacted", substring: "redact-synth-009", mustAppear: false},
		{name: "error_dsn_redacted", substring: "redact-synth-010", mustAppear: false},
		{name: "slice_uri_redacted", substring: "redact-synth-011", mustAppear: false},
		{name: "nested_map_secret_redacted", substring: "redact-synth-012", mustAppear: false},
		{name: "deep_map_dsn_redacted", substring: "redact-synth-013", mustAppear: false},
		{name: "nested_slice_dsn_redacted", substring: "redact-synth-014", mustAppear: false},
		{name: "obj_marshaler_redacted", substring: "redact-synth-015", mustAppear: false},
		{name: "arr_marshaler_redacted", substring: "redact-synth-016", mustAppear: false},
		{name: "stringer_redacted", substring: "redact-synth-017", mustAppear: false},
		{name: "nested_safe_field_preserved", substring: `"safe_field":"safe-synth-001"`, mustAppear: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			contains := strings.Contains(output, tt.substring)
			if tt.mustAppear && !contains {
				t.Errorf("expected %s in output, got: %s", tt.substring, output)
			}
			if !tt.mustAppear && contains {
				t.Errorf("sensitive value %q leaked in output: %s", tt.substring, output)
			}
		})
	}
}

func TestLogger_RedactionEdgeCases(t *testing.T) {
	t.Parallel()

	buf := new(syncerBuffer)
	logger, err := NewLoggerWithSink("info", buf)
	if err != nil {
		t.Fatalf("NewLoggerWithSink failed: %v", err)
	}
	logger.Debug("dropped-debug-entry", zap.String("plain", "hidden"))
	logger.Info("",
		zap.Error(errors.New("plain error")),
		zap.Error(nil),
		zap.Stringer("nil_str", nil),
		zap.Reflect("obj_reflect", redactionTestObj{
			secret: strings.Join([]string{"redact", "edge", "001"}, "-"),
			url:    strings.Join([]string{"https://u", "redact-edge-002@edge.invalid/v1"}, ":"),
		}),
		zap.Int("count", 1),
	)
	_ = SyncLogger(logger)

	out := buf.String()
	for _, leaked := range [...]string{"dropped-debug-entry", "redact-edge-001", "redact-edge-002"} {
		if strings.Contains(out, leaked) {
			t.Errorf("unexpected string %q in output: %s", leaked, out)
		}
	}
	if !strings.Contains(out, "plain error") {
		t.Errorf("expected plain error preserved, got: %s", out)
	}
	if got := sanitizeLogText(""); got != "" {
		t.Fatalf("sanitizeLogText(\"\") = %q, want empty", got)
	}
	if got := redactField(zap.String("plain", "ok")); got.String != "ok" {
		t.Fatalf("redactField plain string = %q, want ok", got.String)
	}
	if got := redactField(zap.Int("n", 7)); got.Integer != 7 {
		t.Fatalf("redactField int = %d, want 7", got.Integer)
	}
}

func TestLogger_TraceFieldsAndContext(t *testing.T) {
	t.Parallel()

	traceID := trace.TraceID{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	spanID := trace.SpanID{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
	validSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})

	tests := [...]struct {
		buildCtx                  func(t *testing.T) context.Context
		name, wantTrace, wantSpan string
		wantFields                int
		nilLogger                 bool
	}{
		{
			name:       "nil_context",
			buildCtx:   func(*testing.T) context.Context { return nil },
			wantFields: 0,
		},
		{
			name:       "context_without_span",
			buildCtx:   func(t *testing.T) context.Context { return t.Context() },
			wantFields: 0,
		},
		{
			name:       "valid_span_context",
			buildCtx:   func(t *testing.T) context.Context { return trace.ContextWithSpanContext(t.Context(), validSC) },
			wantFields: 2,
			wantTrace:  traceID.String(),
			wantSpan:   spanID.String(),
		},
		{
			name:       "nil_logger_returns_nop",
			buildCtx:   func(t *testing.T) context.Context { return trace.ContextWithSpanContext(t.Context(), validSC) },
			wantFields: 2,
			nilLogger:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := tt.buildCtx(t)
			fields := TraceFields(ctx)
			if len(fields) != tt.wantFields {
				t.Fatalf("TraceFields() len = %d, want %d", len(fields), tt.wantFields)
			}

			if tt.nilLogger {
				l := LoggerWithContext(ctx, nil)
				if l == nil {
					t.Fatal("expected non-nil nop logger")
				}
				l.Info("noop")
				return
			}

			buf := new(syncerBuffer)
			base, err := NewLoggerWithSink("info", buf)
			if err != nil {
				t.Fatalf("NewLoggerWithSink failed: %v", err)
			}

			correlated := LoggerWithContext(ctx, base)
			correlated.Info("trace check")
			if syncErr := SyncLogger(correlated); syncErr != nil {
				t.Fatalf("SyncLogger failed: %v", syncErr)
			}

			out := buf.String()
			if tt.wantTrace != "" {
				if !strings.Contains(out, `"trace_id":"`+tt.wantTrace+`"`) {
					t.Errorf("missing trace_id in output: %s", out)
				}
				if !strings.Contains(out, `"span_id":"`+tt.wantSpan+`"`) {
					t.Errorf("missing span_id in output: %s", out)
				}
			} else if strings.Contains(out, "trace_id") || strings.Contains(out, "span_id") {
				t.Errorf("unexpected trace/span fields in output: %s", out)
			}
		})
	}
}

func TestLogger_SyncLogger(t *testing.T) {
	t.Parallel()

	sentinelErr := errors.New("synth-sync-failure")

	tests := [...]struct {
		syncErr, wantIs    error
		name               string
		nilLogger, wantErr bool
	}{
		{name: "nil logger", nilLogger: true, wantErr: false},
		{name: "nil sync error", syncErr: nil, wantErr: false},
		{name: "unix EINVAL suppressed", syncErr: unix.EINVAL, wantErr: false},
		{name: "unix ENOTTY suppressed", syncErr: unix.ENOTTY, wantErr: false},
		{name: "unix EBADF suppressed", syncErr: unix.EBADF, wantErr: false},
		{name: "unix EIO propagated", syncErr: unix.EIO, wantErr: true, wantIs: unix.EIO},
		{name: "custom error propagated", syncErr: sentinelErr, wantErr: true, wantIs: sentinelErr},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var logger *zap.Logger
			if !tt.nilLogger {
				var err error
				logger, err = NewLoggerWithSink("info", new(syncerBuffer{syncErr: tt.syncErr}))
				if err != nil {
					t.Fatalf("NewLoggerWithSink failed: %v", err)
				}
			}

			err := SyncLogger(logger)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				if tt.wantIs != nil && !errors.Is(err, tt.wantIs) {
					t.Errorf("errors.Is(%v, %v) = false", err, tt.wantIs)
				}
				return
			}
			if err != nil {
				t.Fatalf("expected nil error, got: %v", err)
			}
		})
	}
}
