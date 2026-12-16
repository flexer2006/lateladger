package kafka

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func TestRecordHeaderCarrier(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		run  func(*testing.T, *RecordHeaderCarrier)
		name string
	}{
		{
			name: "set_and_case_insensitive_get",
			run: func(t *testing.T, c *RecordHeaderCarrier) {
				t.Helper()
				c.Set("traceparent", synthTraceParentHex)
				if val := c.Get("traceparent"); val != synthTraceParentHex {
					t.Fatalf("unexpected traceparent: %s", val)
				}
				if val := c.Get("TRACEPARENT"); val != synthTraceParentHex {
					t.Fatalf("expected case-insensitive match for TRACEPARENT, got: %s", val)
				}
			},
		},
		{
			name: "overwrite_case_insensitive_key",
			run: func(t *testing.T, c *RecordHeaderCarrier) {
				t.Helper()
				c.Set("X-Synth-Header", "val-synth-001")
				c.Set("x-synth-header", "val-synth-002")
				if val := c.Get("X-Synth-Header"); val != "val-synth-002" {
					t.Fatalf("expected updated value, got: %s", val)
				}
				if len(c.Keys()) != 1 {
					t.Fatalf("expected 1 key after overwrite, got %d", len(c.Keys()))
				}
			},
		},
		{
			name: "keys_and_nonexistent_lookup",
			run: func(t *testing.T, c *RecordHeaderCarrier) {
				t.Helper()
				c.Set("traceparent", synthTraceParentHex)
				c.Set("X-Synth-Header", "val-synth-001")
				if keys := c.Keys(); len(keys) != 2 {
					t.Fatalf("expected 2 keys, got %d", len(keys))
				}
				if val := c.Get("nonexistent"); val != "" {
					t.Fatalf("expected empty string for nonexistent key, got: %s", val)
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var headers []kgo.RecordHeader
			carrier := (*RecordHeaderCarrier)(&headers)
			tc.run(t, carrier)
		})
	}
}

func TestTraceContextInjectionAndExtraction(t *testing.T) {
	prev := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTextMapPropagator(prev)
	})

	tests := [...]struct {
		name, traceHex, spanHex string
		traceFlags              trace.TraceFlags
	}{
		{
			name:       "sampled_span_context",
			traceHex:   synthTraceIDHex,
			spanHex:    synthSpanIDHex,
			traceFlags: trace.FlagsSampled,
		},
		{
			name:       "unsampled_span_context",
			traceHex:   "1234567890abcdef1234567890abcdef",
			spanHex:    "abcdef1234567890",
			traceFlags: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			traceID, err := trace.TraceIDFromHex(tc.traceHex)
			if err != nil {
				t.Fatalf("invalid trace ID hex: %v", err)
			}
			spanID, err := trace.SpanIDFromHex(tc.spanHex)
			if err != nil {
				t.Fatalf("invalid span ID hex: %v", err)
			}
			spanCtx := trace.NewSpanContext(trace.SpanContextConfig{
				TraceID:    traceID,
				SpanID:     spanID,
				TraceFlags: tc.traceFlags,
			})
			ctx := trace.ContextWithSpanContext(t.Context(), spanCtx)

			var headers []kgo.RecordHeader
			InjectTraceContext(ctx, &headers)
			if len(headers) == 0 {
				t.Fatal("expected traceparent header to be injected")
			}

			extractedCtx := ExtractTraceContext(t.Context(), headers)
			extractedSpan := trace.SpanContextFromContext(extractedCtx)

			if extractedSpan.TraceID() != traceID {
				t.Errorf("trace ID mismatch: %s vs %s", extractedSpan.TraceID(), traceID)
			}
			if extractedSpan.SpanID() != spanID {
				t.Errorf("span ID mismatch: %s vs %s", extractedSpan.SpanID(), spanID)
			}
			if extractedSpan.TraceFlags() != tc.traceFlags {
				t.Errorf("trace flags mismatch: %v vs %v", extractedSpan.TraceFlags(), tc.traceFlags)
			}
		})
	}
}
