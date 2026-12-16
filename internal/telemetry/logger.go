package telemetry

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"golang.org/x/sys/unix"
)

const (
	redactedPlaceholder = "[REDACTED]"
	logKeyTimestamp     = "@timestamp"
	logKeyMessage       = "msg"
	logKeyLevel         = "level"
	logKeyCaller        = "caller"
	logKeyTraceID       = "trace_id"
	logKeySpanID        = "span_id"
)

var sensitiveKeySubstrings = [...]string{
	"password",
	"secret",
	"token",
	"dsn",
	"authorization",
	"api_key",
	"private_key",
	"secret_key",
	"access_key",
	"credential",
	"payload",
	"cookie",
	"signature",
}

var (
	dsnCredsRe    = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)([^:@/\s]*):([^@/\s]+)@`)
	bearerTokenRe = regexp.MustCompile(`(?i)\b(bearer)\s+([^\s"',;]+)`)
	kvSecretRe    = regexp.MustCompile(`(?i)\b(password|secret|token|api_key|private_key|secret_key|access_key|credential)=([^\s"',;&]+)`)
)

type scrubbedError struct {
	err error
	msg string
}

func (e scrubbedError) Error() string { return e.msg }

func (e scrubbedError) Unwrap() error { return e.err }

func sanitizeLogText(s string) string {
	if s == "" {
		return s
	}
	if !dsnCredsRe.MatchString(s) && !bearerTokenRe.MatchString(s) && !kvSecretRe.MatchString(s) {
		return s
	}
	out := dsnCredsRe.ReplaceAllString(s, "${1}${2}:"+redactedPlaceholder+"@")
	out = bearerTokenRe.ReplaceAllString(out, "${1} "+redactedPlaceholder)
	out = kvSecretRe.ReplaceAllString(out, "${1}="+redactedPlaceholder)
	return out
}

func scrubMap(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		if isSensitiveKey(k) {
			out[k] = redactedPlaceholder
			continue
		}
		out[k] = scrubValue(v)
	}
	return out
}

func scrubMarshalerField(f zapcore.Field) any {
	enc := zapcore.NewJSONEncoder(zapcore.EncoderConfig{})
	buf, encodeErr := enc.EncodeEntry(zapcore.Entry{}, []zapcore.Field{f})
	if encodeErr != nil {
		return redactedPlaceholder
	}
	var m map[string]any
	unmarshalErr := jsonv2.Unmarshal(buf.Bytes(), &m)
	buf.Free()
	if unmarshalErr != nil {
		return redactedPlaceholder
	}
	return scrubValue(m[f.Key])
}

func scrubValue(v any) any {
	switch val := v.(type) {
	case string:
		return sanitizeLogText(val)
	case error:
		if val == nil {
			return nil
		}
		return sanitizeLogText(val.Error())
	case map[string]any:
		return scrubMap(val)
	case map[string]string:
		out := make(map[string]string, len(val))
		for k, s := range val {
			if isSensitiveKey(k) {
				out[k] = redactedPlaceholder
			} else {
				out[k] = sanitizeLogText(s)
			}
		}
		return out
	case []string:
		out := make([]string, len(val))
		for i, s := range val {
			out[i] = sanitizeLogText(s)
		}
		return out
	case []any:
		out := make([]any, len(val))
		for i, item := range val {
			out[i] = scrubValue(item)
		}
		return out
	case fmt.Stringer:
		return sanitizeLogText(val.String())
	default:
		return v
	}
}

func isSensitiveKey(key string) bool {
	lower := strings.ToLower(key)
	return slices.ContainsFunc(sensitiveKeySubstrings[:], func(sub string) bool {
		return strings.Contains(lower, sub)
	})
}

func fieldNeedsRedaction(f zapcore.Field) bool {
	if isSensitiveKey(f.Key) {
		return true
	}
	if f.Type == zapcore.StringType {
		return sanitizeLogText(f.String) != f.String
	}
	return f.Type == zapcore.ErrorType ||
		f.Type == zapcore.StringerType ||
		f.Type == zapcore.ObjectMarshalerType ||
		f.Type == zapcore.ArrayMarshalerType ||
		f.Type == zapcore.ReflectType
}

func redactField(f zapcore.Field) zapcore.Field {
	if isSensitiveKey(f.Key) {
		return zap.String(f.Key, redactedPlaceholder)
	}
	if f.Type == zapcore.StringType {
		return zap.String(f.Key, sanitizeLogText(f.String))
	}
	if f.Type == zapcore.ErrorType {
		if errVal, ok := f.Interface.(error); ok && errVal != nil {
			sanitized := sanitizeLogText(errVal.Error())
			if sanitized != errVal.Error() {
				return zap.NamedError(f.Key, scrubbedError{err: errVal, msg: sanitized})
			}
		}
		return f
	}
	if f.Type == zapcore.StringerType {
		if sr, ok := f.Interface.(fmt.Stringer); ok && sr != nil {
			return zap.String(f.Key, sanitizeLogText(sr.String()))
		}
		return f
	}
	if f.Type == zapcore.ObjectMarshalerType || f.Type == zapcore.ArrayMarshalerType {
		return zap.Any(f.Key, scrubMarshalerField(f))
	}
	if f.Type == zapcore.ReflectType {
		if _, isMarshaler := f.Interface.(zapcore.ObjectMarshaler); isMarshaler {
			return zap.Any(f.Key, scrubMarshalerField(f))
		}
		return zap.Any(f.Key, scrubValue(f.Interface))
	}
	return f
}

func redactFields(fields []zapcore.Field) []zapcore.Field {
	if len(fields) == 0 {
		return fields
	}
	if !slices.ContainsFunc(fields, fieldNeedsRedaction) {
		return fields
	}
	sanitized := slices.Clone(fields)
	for i, f := range sanitized {
		if fieldNeedsRedaction(f) {
			sanitized[i] = redactField(f)
		}
	}
	return sanitized
}

type redactingCore struct {
	zapcore.Core
}

func wrapRedactingCore(c zapcore.Core) zapcore.Core {
	return new(redactingCore{Core: c})
}

func (r *redactingCore) With(fields []zapcore.Field) zapcore.Core {
	return new(redactingCore{Core: r.Core.With(redactFields(fields))})
}

func (r *redactingCore) Check(entry zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if r.Enabled(entry.Level) {
		return ce.AddCore(entry, r)
	}
	return ce
}

func (r *redactingCore) Write(entry zapcore.Entry, fields []zapcore.Field) error {
	entry.Message = sanitizeLogText(entry.Message)
	return r.Core.Write(entry, redactFields(fields))
}

func NewLogger(levelStr string) (*zap.Logger, error) {
	return NewLoggerWithSink(levelStr, zapcore.Lock(os.Stdout))
}

func NewLoggerWithSink(levelStr string, sink zapcore.WriteSyncer) (*zap.Logger, error) {
	level := zapcore.InfoLevel
	if levelStr != "" {
		parsed, err := zapcore.ParseLevel(levelStr)
		if err != nil {
			return nil, fmt.Errorf("parse log level %q: %w", levelStr, err)
		}
		level = parsed
	}

	encCfg := zap.NewProductionEncoderConfig()
	encCfg.EncodeTime = zapcore.RFC3339NanoTimeEncoder
	encCfg.TimeKey = logKeyTimestamp
	encCfg.EncodeDuration = zapcore.MillisDurationEncoder
	encCfg.MessageKey = logKeyMessage
	encCfg.LevelKey = logKeyLevel
	encCfg.CallerKey = logKeyCaller

	encoder := zapcore.NewJSONEncoder(encCfg)
	baseCore := zapcore.NewCore(encoder, sink, level)
	core := wrapRedactingCore(baseCore)

	logger := zap.New(
		core,
		zap.AddCaller(),
		zap.AddStacktrace(zapcore.ErrorLevel),
	)

	return logger, nil
}

func TraceFields(ctx context.Context) []zap.Field {
	if ctx == nil {
		return nil
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return nil
	}
	return []zap.Field{
		zap.String(logKeyTraceID, sc.TraceID().String()),
		zap.String(logKeySpanID, sc.SpanID().String()),
	}
}

func LoggerWithContext(ctx context.Context, logger *zap.Logger) *zap.Logger {
	if logger == nil {
		return zap.NewNop()
	}
	fields := TraceFields(ctx)
	if len(fields) == 0 {
		return logger
	}
	return logger.WithLazy(fields...)
}

func SyncLogger(logger *zap.Logger) error {
	if logger == nil {
		return nil
	}
	err := logger.Sync()
	if err == nil ||
		errors.Is(err, unix.EINVAL) ||
		errors.Is(err, unix.ENOTTY) ||
		errors.Is(err, unix.EBADF) {
		return nil
	}
	return fmt.Errorf("sync logger: %w", err)
}
