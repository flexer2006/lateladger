package telemetry

import (
	"bytes"
	"cmp"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

const (
	defaultServiceName       = "lateledger"
	defaultEnvironment       = "production"
	defaultOTLPExportTimeout = 5 * time.Second
	otlpTracesPath           = "/v1/traces"
	otlpContentTypeJSON      = "application/json"
	otlpHTTPStatusMin        = 200
	otlpHTTPStatusMax        = 299
	decimalBase              = 10
)

type TracerConfig struct {
	OTLPHeaders                            map[string]string
	ServiceName, Environment, OTLPEndpoint string
	ExportTimeout                          time.Duration
	Disabled                               bool
}

type otlpKeyValue struct {
	Value otlpAnyValue `json:"value"`
	Key   string       `json:"key"`
}

type otlpAnyValue struct {
	BoolValue   *bool    `json:"boolValue,omitempty"`
	StringValue *string  `json:"stringValue,omitempty"`
	IntValue    *string  `json:"intValue,omitempty"`
	DoubleValue *float64 `json:"doubleValue,omitempty"`
}

type otlpResource struct {
	Attributes []otlpKeyValue `json:"attributes,omitempty"`
}

type otlpScope struct {
	Name    string `json:"name,omitempty"`
	Version string `json:"version,omitempty"`
}

type otlpStatus struct {
	Message string `json:"message,omitempty"`
	Code    int    `json:"code"`
}

type otlpSpan struct {
	TraceID           string         `json:"traceId"`
	SpanID            string         `json:"spanId"`
	ParentSpanID      string         `json:"parentSpanId,omitempty"`
	Name              string         `json:"name"`
	StartTimeUnixNano string         `json:"startTimeUnixNano"`
	EndTimeUnixNano   string         `json:"endTimeUnixNano"`
	Attributes        []otlpKeyValue `json:"attributes,omitempty"`
	Status            otlpStatus     `json:"status"`
	Kind              int            `json:"kind"`
}

type otlpScopeSpans struct {
	Scope otlpScope  `json:"scope"`
	Spans []otlpSpan `json:"spans"`
}

type otlpResourceSpans struct {
	Resource   otlpResource     `json:"resource"`
	ScopeSpans []otlpScopeSpans `json:"scopeSpans"`
}

type otlpExportTraceRequest struct {
	ResourceSpans []otlpResourceSpans `json:"resourceSpans"`
}

type otlpHTTPExporter struct {
	headers  map[string]string
	client   *http.Client
	endpoint string
}

func resolveOTLPEndpoint(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", nil
	}
	candidate := trimmed
	if !strings.Contains(candidate, "://") {
		candidate = "http://" + candidate
	}
	u, err := url.Parse(candidate)
	if err != nil {
		return "", fmt.Errorf("invalid telemetry.otlp_endpoint %q: %w", raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("invalid telemetry.otlp_endpoint %q: unsupported scheme %q", raw, u.Scheme)
	}
	if strings.TrimSpace(u.Host) == "" {
		return "", fmt.Errorf("invalid telemetry.otlp_endpoint %q: host must not be empty", raw)
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = otlpTracesPath
	}
	return u.String(), nil
}

func newOTLPHTTPExporter(endpoint string, headers map[string]string, timeout time.Duration) *otlpHTTPExporter {
	var copiedHeaders map[string]string
	if len(headers) > 0 {
		copiedHeaders = maps.Clone(headers)
	}
	return new(otlpHTTPExporter{
		endpoint: endpoint,
		headers:  copiedHeaders,
		client:   new(http.Client{Timeout: cmp.Or(timeout, defaultOTLPExportTimeout)}),
	})
}

func toOTLPAttributes(attrs []attribute.KeyValue) []otlpKeyValue {
	if len(attrs) == 0 {
		return nil
	}
	out := make([]otlpKeyValue, 0, len(attrs))
	for _, attr := range attrs {
		kv := otlpKeyValue{Key: string(attr.Key)}
		switch attr.Value.Type() {
		case attribute.BOOL:
			kv.Value.BoolValue = new(attr.Value.AsBool())
		case attribute.INT64:
			kv.Value.IntValue = new(strconv.FormatInt(attr.Value.AsInt64(), decimalBase))
		case attribute.FLOAT64:
			kv.Value.DoubleValue = new(attr.Value.AsFloat64())
		case attribute.EMPTY, attribute.STRING, attribute.BOOLSLICE, attribute.INT64SLICE, attribute.FLOAT64SLICE, attribute.STRINGSLICE, attribute.BYTESLICE, attribute.SLICE, attribute.MAP:
			kv.Value.StringValue = new(attr.Value.String())
		default:
			kv.Value.StringValue = new(attr.Value.String())
		}
		out = append(out, kv)
	}
	return out
}

func buildOTLPTracePayload(spans []sdktrace.ReadOnlySpan) ([]byte, error) {
	var resAttrs []otlpKeyValue
	if res := spans[0].Resource(); res != nil {
		resAttrs = toOTLPAttributes(res.Attributes())
	}

	otlpSpans := make([]otlpSpan, 0, len(spans))
	for _, s := range spans {
		sc := s.SpanContext()
		item := otlpSpan{
			TraceID:           sc.TraceID().String(),
			SpanID:            sc.SpanID().String(),
			Name:              s.Name(),
			Kind:              int(s.SpanKind()),
			StartTimeUnixNano: strconv.FormatInt(s.StartTime().UnixNano(), decimalBase),
			EndTimeUnixNano:   strconv.FormatInt(s.EndTime().UnixNano(), decimalBase),
			Attributes:        toOTLPAttributes(s.Attributes()),
			Status: otlpStatus{
				Code:    int(s.Status().Code),
				Message: s.Status().Description,
			},
		}
		if parent := s.Parent(); parent.IsValid() {
			item.ParentSpanID = parent.SpanID().String()
		}
		otlpSpans = append(otlpSpans, item)
	}

	req := otlpExportTraceRequest{
		ResourceSpans: []otlpResourceSpans{
			{
				Resource: otlpResource{Attributes: resAttrs},
				ScopeSpans: []otlpScopeSpans{
					{
						Scope: otlpScope{
							Name:    spans[0].InstrumentationScope().Name,
							Version: spans[0].InstrumentationScope().Version,
						},
						Spans: otlpSpans,
					},
				},
			},
		},
	}
	return jsonv2.Marshal(&req)
}

func (e *otlpHTTPExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	if len(spans) == 0 {
		return nil
	}
	payload, err := buildOTLPTracePayload(spans)
	if err != nil {
		return fmt.Errorf("marshal otlp spans: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build otlp export request: %w", err)
	}
	req.Header.Set("Content-Type", otlpContentTypeJSON)
	for k, v := range e.headers {
		req.Header.Set(k, v)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return fmt.Errorf("otlp export request failed: %w", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode < otlpHTTPStatusMin || resp.StatusCode > otlpHTTPStatusMax {
		return fmt.Errorf("otlp collector returned status %d", resp.StatusCode)
	}
	return nil
}

func (e *otlpHTTPExporter) Shutdown(_ context.Context) error {
	e.client.CloseIdleConnections()
	return nil
}

func InitTracer(_ context.Context, cfg TracerConfig) (trace.TracerProvider, func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	if cfg.Disabled {
		tp := noop.NewTracerProvider()
		otel.SetTracerProvider(tp)
		return tp, func(context.Context) error { return nil }, nil
	}

	endpoint, err := resolveOTLPEndpoint(cfg.OTLPEndpoint)
	if err != nil {
		return nil, nil, err
	}

	cfg.ServiceName = cmp.Or(cfg.ServiceName, defaultServiceName)
	cfg.Environment = cmp.Or(cfg.Environment, defaultEnvironment)

	res := resource.NewWithAttributes(
		semconv.SchemaURL,
		semconv.ServiceName(cfg.ServiceName),
		semconv.DeploymentEnvironmentNameKey.String(cfg.Environment),
	)

	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
		sdktrace.WithResource(res),
	}
	if endpoint != "" {
		exp := newOTLPHTTPExporter(endpoint, cfg.OTLPHeaders, cfg.ExportTimeout)
		opts = append(opts, sdktrace.WithBatcher(exp))
	}

	tp := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)

	shutdown := func(shutCtx context.Context) error {
		if shutCtx == nil {
			return errors.New("tracer shutdown context must not be nil")
		}
		if shutErr := tp.Shutdown(shutCtx); shutErr != nil {
			return fmt.Errorf("failed to shutdown TracerProvider: %w", shutErr)
		}
		return nil
	}

	return tp, shutdown, nil
}
