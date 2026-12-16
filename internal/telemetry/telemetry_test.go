package telemetry

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/netutil"
)

const (
	synthTraceID          = "0102030405060708090a0b0c0d0e0f10"
	synthSpanID           = "0102030405060708"
	synthTraceParent      = "00-" + synthTraceID + "-" + synthSpanID + "-01"
	synthTopic            = "topic-synth-001"
	synthServiceName      = "svc-synth-001"
	synthTracerName       = "tracer-synth-001"
	testHTTPClientTimeout = 3 * time.Second
)

type shutdownableServer interface {
	Shutdown(ctx context.Context) error
}

func startTestTelemetryServer(t *testing.T, reg *prometheus.Registry, checkers []HealthChecker) (*Server, *http.Client) {
	t.Helper()

	srv, err := NewServer(t.Context(), "127.0.0.1", 0, reg, checkers, nil)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Start()
	}()
	t.Cleanup(func() { shutdownTestServer(t, srv, errCh) })

	client := new(http.Client{Timeout: testHTTPClientTimeout})
	t.Cleanup(client.CloseIdleConnections)

	return srv, client
}

func shutdownTestServer(t *testing.T, srv shutdownableServer, errCh <-chan error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 2*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Errorf("server shutdown failed: %v", err)
	}
	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("unexpected server exit error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Errorf("timed out waiting for server exit")
	}
}

func httpGet(t *testing.T, client *http.Client, url string) (*http.Response, error) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	return client.Do(req)
}

func recordAllMetrics(m *Metrics) {
	m.RecordIngestRequest(MethodIngestUsage, GRPCStatusOK, GRPCCodeOK, 1500*time.Microsecond)
	m.RecordIngestRequest(MethodIngestStream, GRPCStatusOK, GRPCCodeOK, time.Millisecond)
	m.RecordIngestRequest(MethodIngestUsage, "ResourceExhausted", "8", time.Millisecond)
	m.RecordIngest429Rejection(RejectionReasonQuotaExceeded)
	m.RecordAdmittedEvent(MethodIngestUsage)
	m.RecordAdmittedEvent(MethodIngestStream)
	m.IncActiveStreams()

	m.SetCircuitBreakerState(ResourceRedis, 0)
	m.RecordCircuitBreakerTrip(CircuitBreakerTripReasonConsecutiveTimeouts)
	m.RecordAdmissionFallback(FallbackReasonBreakerOpen)
	m.ObserveAdmissionDuration(AdmissionModeRedisLua, 800*time.Microsecond)
	m.SetAdmissionCurrentEpoch(ResourcePostgres, 42)

	m.RecordKafkaProduce(synthTopic, 3*time.Millisecond, nil)
	m.RecordInboxBatch(synthTopic, 0, 12*time.Millisecond, 1, 1, 0, 1)
	m.SetKafkaConsumerLag(synthTopic, "0", 15)

	m.ObserveCloserEvaluation(25 * time.Millisecond)
	m.IncCloserWindowsClosed()
	m.IncCloserRetries()
	m.SetWindowClosureLag(60 * time.Second)
	m.IncCloserDrainLagHigh()
	m.IncKafkaDLQ(synthTopic, "decode_error")
	m.IncKafkaRewind(synthTopic, "0")
	m.SetKafkaWorkerQueueDepth(synthTopic, 3)
}

func TestMetrics_RegistrationAndCollection(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	if m == nil {
		t.Fatal("expected non-nil Metrics")
	}

	recordAllMetrics(m)

	metricFamilies, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather metrics: %v", err)
	}

	foundMetrics := make(map[string]bool, len(metricFamilies))
	for _, mf := range metricFamilies {
		foundMetrics[mf.GetName()] = true
	}

	tests := [...]struct {
		metric string
	}{
		{metric: "lateledger_grpc_requests_total"},
		{metric: "lateledger_grpc_request_duration_seconds"},
		{metric: "lateledger_grpc_429_rejections_total"},
		{metric: "lateledger_ingest_admitted_events_total"},
		{metric: "lateledger_grpc_active_streams"},
		{metric: "lateledger_redis_circuit_breaker_state"},
		{metric: "lateledger_redis_circuit_breaker_trips_total"},
		{metric: "lateledger_admission_fallback_total"},
		{metric: "lateledger_admission_duration_seconds"},
		{metric: "lateledger_admission_current_epoch"},
		{metric: "lateledger_kafka_produced_events_total"},
		{metric: "lateledger_kafka_produce_duration_seconds"},
		{metric: "lateledger_kafka_consumed_records_total"},
		{metric: "lateledger_kafka_batch_duration_seconds"},
		{metric: "lateledger_kafka_deduplicated_events_total"},
		{metric: "lateledger_kafka_consumer_lag"},
		{metric: "lateledger_closer_evaluation_duration_seconds"},
		{metric: "lateledger_closer_windows_closed_total"},
		{metric: "lateledger_closer_retries_total"},
		{metric: "lateledger_closer_late_events_total"},
		{metric: "lateledger_closer_window_closure_lag_seconds"},
		{metric: "lateledger_window_drain_lag_high"},
		{metric: "lateledger_kafka_dlq_events_total"},
		{metric: "lateledger_kafka_rewinds_total"},
		{metric: "lateledger_kafka_worker_queue_depth"},
	}

	for _, tt := range tests {
		t.Run(tt.metric, func(t *testing.T) {
			t.Parallel()
			if !foundMetrics[tt.metric] {
				t.Errorf("missing expected metric: %s", tt.metric)
			}
		})
	}
}

func gatherSeriesCount(t *testing.T, reg *prometheus.Registry) int {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}
	total := 0
	for _, mf := range families {
		total += len(mf.GetMetric())
	}
	return total
}

func gatherMetricValue(t *testing.T, reg *prometheus.Registry, metricName string, wantLabels map[string]string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != metricName {
			continue
		}
		for _, metric := range mf.GetMetric() {
			if len(wantLabels) != len(metric.GetLabel()) {
				continue
			}
			matched := true
			for _, lbl := range metric.GetLabel() {
				if wantVal, ok := wantLabels[lbl.GetName()]; !ok || wantVal != lbl.GetValue() {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
			if c := metric.GetCounter(); c != nil {
				return c.GetValue()
			}
			if g := metric.GetGauge(); g != nil {
				return g.GetValue()
			}
		}
	}
	t.Fatalf("metric %s with labels %v not found", metricName, wantLabels)
	return 0
}

func TestMetrics_NilReceiverSafety(t *testing.T) {
	t.Parallel()

	receivers := [...]struct {
		metrics *Metrics
		name    string
	}{
		{name: "nil_receiver", metrics: nil},
		{name: "zero_value_receiver", metrics: new(Metrics)},
	}

	for _, tc := range receivers {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			m := tc.metrics
			m.RecordIngestRequest(MethodIngestUsage, GRPCStatusOK, GRPCCodeOK, time.Millisecond)
			m.RecordIngestRequest(MethodIngestStream, "Internal", "13", time.Millisecond)
			m.RecordIngest429Rejection(RejectionReasonQuotaExceeded)
			m.RecordIngest429Rejection("unbounded-synth-reason")
			m.RecordAdmittedEvent(MethodIngestUsage)
			m.RecordAdmittedEvent(MethodIngestStream)
			m.IncActiveStreams()
			m.DecActiveStreams()
			m.SetCircuitBreakerState(ResourceRedis, 2)
			m.RecordCircuitBreakerTrip(CircuitBreakerTripReasonConsecutiveTimeouts)
			m.RecordCircuitBreakerTrip(CircuitBreakerTripReasonThreshold)
			m.RecordAdmissionFallback(FallbackReasonDegraded)
			m.RecordAdmissionFallback(FallbackReasonBreakerOpen)
			m.SetAdmissionCurrentEpoch(ResourcePostgres, 10)
			m.SetAdmissionCurrentEpoch(ResourceRehydrate, 20)
			m.SetAdmissionCurrentEpoch("synth-res", 30)
			m.ObserveAdmissionDuration(AdmissionModeRedisLua, time.Millisecond)
			m.ObserveAdmissionDuration(AdmissionModePostgresFallback, time.Millisecond)
			m.RecordKafkaProduce(synthTopic, time.Millisecond, nil)
			m.RecordKafkaProduce(synthTopic, time.Millisecond, errors.New("synth produce error"))
			m.RecordInboxBatch(synthTopic, 0, time.Millisecond, 5, 2, 1, 1)
			m.SetKafkaConsumerLag(synthTopic, "0", 10)
			m.ObserveCloserEvaluation(time.Second)
			m.IncCloserWindowsClosed()
			m.IncCloserRetries()
			m.SetWindowClosureLag(5 * time.Second)
			m.IncCloserDrainLagHigh()
			m.IncKafkaDLQ(synthTopic, "decode_error")
			m.IncKafkaRewind(synthTopic, "0")
			m.SetKafkaWorkerQueueDepth(synthTopic, 1)
		})
	}
}

func TestMetrics_429CardinalityClamp(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)

	m.RecordIngest429Rejection(RejectionReasonQuotaExceeded)
	m.RecordIngest429Rejection("quota_exceeded")
	m.RecordIngest429Rejection(RejectionReasonInvalidAmount)

	const unboundedCount = 500
	for i := range unboundedCount {
		dynamicReason := fmt.Sprintf("unbounded-reason-%04d", i)
		m.RecordIngest429Rejection(dynamicReason)
		m.Ingest429RejectionsTotal.WithLabelValues(dynamicReason).Inc()
	}

	if got := gatherMetricValue(t, reg, "lateledger_grpc_429_rejections_total", map[string]string{labelReason: RejectionReasonOther}); got != float64(unboundedCount*2) {
		t.Errorf("clamped %q counter = %v, want %d", RejectionReasonOther, got, unboundedCount*2)
	}
	if got := gatherMetricValue(t, reg, "lateledger_grpc_429_rejections_total", map[string]string{labelReason: RejectionReasonQuotaExceeded}); got != 2 {
		t.Errorf("allowlisted %q counter = %v, want 2", RejectionReasonQuotaExceeded, got)
	}
	if got := gatherMetricValue(t, reg, "lateledger_grpc_429_rejections_total", map[string]string{labelReason: RejectionReasonInvalidAmount}); got != 1 {
		t.Errorf("allowlisted %q counter = %v, want 1", RejectionReasonInvalidAmount, got)
	}

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() == "lateledger_grpc_429_rejections_total" {
			if got := len(mf.GetMetric()); got > 7 {
				t.Fatalf("429 rejections cardinality exceeded allowlist bound: got %d series", got)
			}
			for _, metric := range mf.GetMetric() {
				for _, lbl := range metric.GetLabel() {
					if lbl.GetName() == labelReason && strings.HasPrefix(lbl.GetValue(), "unbounded-") {
						t.Errorf("unbounded rejection reason leaked into series: %q", lbl.GetValue())
					}
				}
			}
		}
	}
}

func TestMetrics_MonotonicAdmissionEpoch_Concurrent(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)

	const (
		goroutines = 16
		perWorker  = 250
		maxEpoch   = int64(goroutines * perWorker)
	)

	resources := [...]string{ResourcePostgres, ResourceRehydrate, "res-synth-001"}
	var wg sync.WaitGroup
	for _, res := range resources {
		for g := range goroutines {
			wg.Go(func() {
				base := int64(g * perWorker)
				for i := range perWorker {
					m.SetAdmissionCurrentEpoch(res, base+int64(i)+1)
					m.SetAdmissionCurrentEpoch(res, int64(i))
				}
				m.SetAdmissionCurrentEpoch(res, 1)
			})
		}
	}
	wg.Wait()

	for _, res := range resources {
		if got := gatherMetricValue(t, reg, "lateledger_admission_current_epoch", map[string]string{labelResource: res}); got != float64(maxEpoch) {
			t.Errorf("AdmissionCurrentEpoch(%q) = %v, want %d", res, got, maxEpoch)
		}
		m.SetAdmissionCurrentEpoch(res, maxEpoch-10)
		if got := gatherMetricValue(t, reg, "lateledger_admission_current_epoch", map[string]string{labelResource: res}); got != float64(maxEpoch) {
			t.Errorf("AdmissionCurrentEpoch(%q) decreased to %v, want %d", res, got, maxEpoch)
		}
	}
}

func TestMetrics_RecordersAndInboxBatch(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)

	m.RecordInboxBatch(synthTopic, 2, 15*time.Millisecond, 10, 3, 2, 4)
	m.RecordKafkaProduce(synthTopic, 2*time.Millisecond, nil)
	m.RecordKafkaProduce(synthTopic, 4*time.Millisecond, errors.New("synth-err"))
	m.RecordAdmissionFallback(FallbackReasonDegraded)
	m.RecordCircuitBreakerTrip(CircuitBreakerTripReasonThreshold)
	m.SetWindowClosureLag(45 * time.Second)
	m.IncActiveStreams()
	m.DecActiveStreams()

	if got := gatherMetricValue(t, reg, "lateledger_kafka_consumed_records_total", map[string]string{labelTopic: synthTopic, labelPartition: "2"}); got != 10 {
		t.Errorf("consumed = %v, want 10", got)
	}
	if got := gatherMetricValue(t, reg, "lateledger_kafka_deduplicated_events_total", map[string]string{labelReason: DedupReasonRedelivery}); got != 3 {
		t.Errorf("redeliveries = %v, want 3", got)
	}
	if got := gatherMetricValue(t, reg, "lateledger_kafka_deduplicated_events_total", map[string]string{labelReason: DedupReasonDuplicateEvent}); got != 2 {
		t.Errorf("duplicates = %v, want 2", got)
	}
	if got := gatherMetricValue(t, reg, "lateledger_closer_late_events_total", map[string]string{labelStatus: LateEventStatusAdjusted}); got != 4 {
		t.Errorf("late adjusted = %v, want 4", got)
	}
	if got := gatherMetricValue(t, reg, "lateledger_kafka_produced_events_total", map[string]string{labelTopic: synthTopic, labelStatus: KafkaStatusSuccess}); got != 1 {
		t.Errorf("produced success = %v, want 1", got)
	}
	if got := gatherMetricValue(t, reg, "lateledger_kafka_produced_events_total", map[string]string{labelTopic: synthTopic, labelStatus: KafkaStatusError}); got != 1 {
		t.Errorf("produced error = %v, want 1", got)
	}
	if got := gatherMetricValue(t, reg, "lateledger_admission_fallback_total", map[string]string{labelReason: FallbackReasonDegraded}); got != 1 {
		t.Errorf("fallback degraded = %v, want 1", got)
	}
	if got := gatherMetricValue(t, reg, "lateledger_redis_circuit_breaker_trips_total", map[string]string{labelReason: CircuitBreakerTripReasonThreshold}); got != 1 {
		t.Errorf("cb trips threshold = %v, want 1", got)
	}
	if got := gatherMetricValue(t, reg, "lateledger_closer_window_closure_lag_seconds", nil); got != 45 {
		t.Errorf("window closure lag = %v, want 45", got)
	}
	if got := gatherMetricValue(t, reg, "lateledger_grpc_active_streams", nil); got != 0 {
		t.Errorf("active streams = %v, want 0", got)
	}
}

func TestServer_MetricsScrape(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, path, wantContains string
		wantCode                 int
	}{
		{
			name:         "metrics_endpoint_exposes_registered_metric",
			path:         pathMetrics,
			wantCode:     http.StatusOK,
			wantContains: "lateledger_grpc_requests_total",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reg := prometheus.NewRegistry()
			m := NewMetrics(reg)
			m.RecordIngestRequest(MethodIngestUsage, GRPCStatusOK, GRPCCodeOK, time.Millisecond)

			srv, client := startTestTelemetryServer(t, reg, nil)
			resp, err := httpGet(t, client, "http://"+srv.Addr()+tt.path)
			if err != nil {
				t.Fatalf("GET %s failed: %v", tt.path, err)
			}
			defer func() {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}()

			if resp.StatusCode != tt.wantCode {
				t.Fatalf("expected HTTP %d, got %d", tt.wantCode, resp.StatusCode)
			}

			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatalf("failed to read response body: %v", err)
			}
			if !strings.Contains(string(body), tt.wantContains) {
				t.Errorf("scraped metrics payload does not contain %s", tt.wantContains)
			}
		})
	}
}

func TestServer_HealthEndpoints(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	var dbHealthy atomic.Bool
	dbHealthy.Store(true)

	checkers := [...]HealthChecker{
		HealthCheckFunc{
			CheckName: ResourcePostgres,
			Func: func(context.Context) error {
				if !dbHealthy.Load() {
					return errors.New("db connection pool exhausted")
				}
				return nil
			},
		},
		HealthCheckFunc{
			CheckName: ResourceRedis,
			Func: func(context.Context) error {
				return nil
			},
		},
	}

	srv, client := startTestTelemetryServer(t, reg, checkers[:])

	tests := [...]struct {
		setState               func()
		name, path, wantStatus string
		wantCode               int
	}{
		{
			name:       "healthz_ok",
			path:       pathHealthz,
			wantCode:   http.StatusOK,
			wantStatus: statusOK,
		},
		{
			name:       "livez_ok",
			path:       pathLivez,
			wantCode:   http.StatusOK,
			wantStatus: statusOK,
		},
		{
			name:       "readyz_ready",
			path:       pathReadyz,
			wantCode:   http.StatusOK,
			wantStatus: statusReady,
		},
		{
			name:       "readyz_not_ready_when_db_down",
			setState:   func() { dbHealthy.Store(false) },
			path:       pathReadyz,
			wantCode:   http.StatusServiceUnavailable,
			wantStatus: statusNotReady,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.setState != nil {
				tt.setState()
			}
			resp, reqErr := httpGet(t, client, "http://"+srv.Addr()+tt.path)
			if reqErr != nil {
				t.Fatalf("GET %s failed: %v", tt.path, reqErr)
			}
			defer func() {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}()

			if resp.StatusCode != tt.wantCode {
				t.Errorf("expected %d for %s, got %d", tt.wantCode, tt.path, resp.StatusCode)
			}

			var payload map[string]any
			if decErr := jsonv2.UnmarshalRead(resp.Body, &payload); decErr != nil {
				t.Fatalf("failed to decode %s JSON: %v", tt.path, decErr)
			}
			if payload["status"] != tt.wantStatus {
				t.Errorf("expected status %q, got %v", tt.wantStatus, payload["status"])
			}
		})
	}
}

func TestServer_HealthEndpoints_DegradedRedisCircuitBreaker(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()

	var postgresHealthy atomic.Bool
	var redisHealthy atomic.Bool
	var circuitBreakerOpen atomic.Bool
	postgresHealthy.Store(true)
	circuitBreakerOpen.Store(true)

	checkers := [...]HealthChecker{
		HealthCheckFunc{
			CheckName: ResourcePostgres,
			Func: func(context.Context) error {
				if !postgresHealthy.Load() {
					return errors.New("db connection pool exhausted")
				}
				return nil
			},
		},
		HealthCheckFunc{
			CheckName: ResourceRedis,
			Func: func(context.Context) error {
				if circuitBreakerOpen.Load() {
					return nil
				}
				if !redisHealthy.Load() {
					return errors.New("dial tcp 127.0.0.1:6379: connection refused")
				}
				return nil
			},
		},
	}

	srv, client := startTestTelemetryServer(t, reg, checkers[:])

	tests := [...]struct {
		setState func()
		name     string
		wantCode int
	}{
		{
			name:     "degraded_cb_open_readyz_ok",
			wantCode: http.StatusOK,
		},
		{
			name:     "cb_closed_redis_down_503",
			setState: func() { circuitBreakerOpen.Store(false) },
			wantCode: http.StatusServiceUnavailable,
		},
		{
			name: "cb_open_postgres_down_503",
			setState: func() {
				circuitBreakerOpen.Store(true)
				postgresHealthy.Store(false)
			},
			wantCode: http.StatusServiceUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.setState != nil {
				tt.setState()
			}
			resp, reqErr := httpGet(t, client, "http://"+srv.Addr()+pathReadyz)
			if reqErr != nil {
				t.Fatalf("GET /readyz failed: %v", reqErr)
			}
			defer func() {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}()

			if resp.StatusCode != tt.wantCode {
				t.Errorf("expected HTTP %d, got %d", tt.wantCode, resp.StatusCode)
			}
		})
	}
}

func TestTraceContext_CarrierExtractionAndInjection(t *testing.T) {
	_, shutdown, err := InitTracer(t.Context(), TracerConfig{ServiceName: synthServiceName})
	if err != nil {
		t.Fatalf("InitTracer failed: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 2*time.Second)
		defer cancel()
		if sErr := shutdown(ctx); sErr != nil {
			t.Errorf("tracer shutdown failed: %v", sErr)
		}
	})

	tracer := otel.Tracer(synthTracerName)

	incomingMD := metadata.Pairs(
		"traceparent", synthTraceParent,
	)
	ctx := metadata.NewIncomingContext(t.Context(), incomingMD)

	extractedCtx := ExtractGRPCTraceContext(ctx)

	serverCtx, span := tracer.Start(extractedCtx, MethodIngestUsage, trace.WithSpanKind(trace.SpanKindServer))
	defer span.End()

	sc := span.SpanContext()
	if !sc.IsValid() {
		t.Fatal("expected valid SpanContext")
	}

	if sc.TraceID().String() != synthTraceID {
		t.Errorf("expected TraceID %s, got %s", synthTraceID, sc.TraceID().String())
	}

	if sc.SpanID().String() == synthSpanID {
		t.Errorf("span ID was not updated for child span: %s", sc.SpanID().String())
	}

	tpStr := FormatTraceParent(sc)
	if !strings.HasPrefix(tpStr, traceParentPrefix+synthTraceID+traceParentDash) {
		t.Errorf("unexpected formatted traceparent: %s", tpStr)
	}

	outgoingMD := metadata.MD{}
	otel.GetTextMapPropagator().Inject(serverCtx, MetadataCarrier(outgoingMD))
	outTP := outgoingMD.Get("traceparent")
	if len(outTP) == 0 || outTP[0] != tpStr {
		t.Errorf("outgoing traceparent mismatch: got %v, expected %s", outTP, tpStr)
	}

	ctxTP := TraceParentFromContext(serverCtx)
	if ctxTP != tpStr {
		t.Errorf("TraceParentFromContext mismatch: got %s, expected %s", ctxTP, tpStr)
	}
}

func TestTraceParent_FormatAndParseGrammar(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, input, version, traceID, spanID, flags string
		expectErr                                    bool
	}{
		{
			name:      "valid standard W3C header",
			input:     synthTraceParent,
			expectErr: false,
			version:   "00",
			traceID:   synthTraceID,
			spanID:    synthSpanID,
			flags:     "01",
		},
		{
			name:      "invalid format short segment",
			input:     "00-" + synthTraceID + "-010203040506070-01",
			expectErr: true,
		},
		{
			name:      "invalid version ff",
			input:     "ff-" + synthTraceID + "-" + synthSpanID + "-01",
			expectErr: true,
		},
		{
			name:      "invalid all zero trace id",
			input:     "00-00000000000000000000000000000000-" + synthSpanID + "-01",
			expectErr: true,
		},
		{
			name:      "invalid all zero span id",
			input:     "00-" + synthTraceID + "-0000000000000000-01",
			expectErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			v, tid, sid, f, err := ParseTraceParent(tc.input)
			if tc.expectErr {
				if err == nil {
					t.Fatalf("expected error parsing %s, got nil", tc.input)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error parsing %s: %v", tc.input, err)
			}
			if v != tc.version || tid != tc.traceID || sid != tc.spanID || f != tc.flags {
				t.Errorf("parsed values mismatch: got (%s, %s, %s, %s)", v, tid, sid, f)
			}
		})
	}
}

func TestMetrics_Cardinality(t *testing.T) {
	t.Parallel()

	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	if m == nil {
		t.Fatal("expected non-nil Metrics")
	}

	recordAllMetrics(m)

	baselineSeriesCount := gatherSeriesCount(t, reg)
	t.Logf("Baseline registered series count across all collectors: %d", baselineSeriesCount)

	const iterations = 10000
	for i := range iterations {
		m.RecordAdmittedEvent(MethodIngestUsage)
		m.RecordIngestRequest(MethodIngestUsage, GRPCStatusOK, GRPCCodeOK, 1200*time.Microsecond)
		m.ObserveAdmissionDuration(AdmissionModeRedisLua, 400*time.Microsecond)
		m.RecordKafkaProduce(synthTopic, 1800*time.Microsecond, nil)

		if i%5 == 0 {
			m.RecordAdmittedEvent(MethodIngestStream)
			m.RecordIngestRequest(MethodIngestStream, GRPCStatusOK, GRPCCodeOK, 900*time.Microsecond)
		}
		if i%10 == 0 {
			m.RecordIngest429Rejection(RejectionReasonQuotaExceeded)
			m.RecordIngestRequest(MethodIngestUsage, "ResourceExhausted", "8", time.Millisecond)
		}
	}

	finalFamilies, err := reg.Gather()
	if err != nil {
		t.Fatalf("failed to gather final metrics: %v", err)
	}

	finalSeriesCount := 0
	forbiddenLabels := map[string]bool{
		"tenant_id":       true,
		"tenant":          true,
		"account_id":      true,
		"account":         true,
		"meter_id":        true,
		"meter":           true,
		"idempotency_key": true,
		"event_id":        true,
	}

	for _, mf := range finalFamilies {
		finalSeriesCount += len(mf.GetMetric())
		for _, metric := range mf.GetMetric() {
			for _, label := range metric.GetLabel() {
				if forbiddenLabels[label.GetName()] {
					t.Errorf("cardinality violation: forbidden dynamic label %q detected in metric %q",
						label.GetName(), mf.GetName())
				}
			}
		}
	}
	t.Logf("Final registered series count after %d distinct admissions: %d", iterations, finalSeriesCount)

	const expectedAdmitted = 1 + iterations
	if got := gatherMetricValue(t, reg, "lateledger_ingest_admitted_events_total", map[string]string{labelMethod: MethodIngestUsage}); got != float64(expectedAdmitted) {
		t.Errorf("expected %d admitted events recorded, got %f", expectedAdmitted, got)
	}

	deltaSeries := finalSeriesCount - baselineSeriesCount
	if deltaSeries != 0 {
		t.Errorf("cardinality leak detected: expected 0 delta series after %d distinct admissions, got %d delta series",
			iterations, deltaSeries)
	}
}

func TestServer_SocketOptions(t *testing.T) {
	t.Parallel()

	srv, err := NewServer(t.Context(), "127.0.0.1", 0, prometheus.NewRegistry(), nil, nil)
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.WithoutCancel(t.Context())) })

	if !strings.HasPrefix(srv.Addr(), "127.0.0.1:") {
		t.Fatalf("expected server to bind 127.0.0.1, got %q", srv.Addr())
	}
	if verifyErr := netutil.VerifyListenerOptions(srv.listener, netutil.DefaultTCPOptions()); verifyErr != nil {
		t.Fatalf("VerifyListenerOptions failed: %v", verifyErr)
	}
}

func TestInitTracer_OTLPHTTPExportAndFailFast(t *testing.T) {
	t.Parallel()

	for _, badEndpoint := range [...]string{"://bad-endpoint", "ftp://collector.invalid:4318", "http://"} {
		_, _, badErr := InitTracer(t.Context(), TracerConfig{
			ServiceName:  synthServiceName,
			Environment:  "test",
			OTLPEndpoint: badEndpoint,
		})
		if badErr == nil {
			t.Fatalf("InitTracer(%q) expected fail-fast error, got nil", badEndpoint)
		}
	}

	var mu sync.Mutex
	var gotPath, gotContentType, gotHeader, gotBody string
	var requests atomic.Int32
	collector := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotPath = r.URL.Path
		gotContentType = r.Header.Get("Content-Type")
		gotHeader = r.Header.Get("X-Synth-Header")
		gotBody = string(body)
		mu.Unlock()
		requests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	collector.Start()

	tp, shutdown, err := InitTracer(t.Context(), TracerConfig{
		ServiceName:   synthServiceName,
		Environment:   "test",
		OTLPEndpoint:  collector.URL,
		OTLPHeaders:   map[string]string{"X-Synth-Header": "hdr-val-01"},
		ExportTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("InitTracer failed: %v", err)
	}

	_, span := tp.Tracer(synthTracerName).Start(t.Context(), "synth-otlp-op",
		trace.WithAttributes(
			attribute.Bool("ok", true),
			attribute.Int64("count", 7),
			attribute.Float64("ratio", 1.5),
			attribute.String("tenant", "t-1"),
		),
	)
	span.SetStatus(codes.Ok, "done")
	span.End()

	var nilCtx context.Context
	if nilErr := shutdown(nilCtx); nilErr == nil {
		t.Fatal("expected error when shutdown called with nil context")
	}

	shutCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if shutErr := shutdown(shutCtx); shutErr != nil {
		t.Fatalf("tracer shutdown failed: %v", shutErr)
	}

	if requests.Load() == 0 {
		t.Fatal("expected OTLP/HTTP export request to collector, got 0 requests")
	}
	mu.Lock()
	defer mu.Unlock()
	if gotPath != "/v1/traces" {
		t.Errorf("OTLP export path = %q, want /v1/traces", gotPath)
	}
	if !strings.Contains(gotContentType, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", gotContentType)
	}
	if gotHeader != "hdr-val-01" {
		t.Errorf("X-Synth-Header = %q, want hdr-val-01", gotHeader)
	}
	for _, wantSub := range [...]string{`"resourceSpans"`, `"scopeSpans"`, `"spans"`, `"synth-otlp-op"`, `"traceId"`, `"spanId"`, `"boolValue"`, `"intValue"`, `"doubleValue"`, `"stringValue"`} {
		if !strings.Contains(gotBody, wantSub) {
			t.Errorf("OTLP payload missing %s: %s", wantSub, gotBody)
		}
	}

	errCollector := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	errCollector.Start()
	exp := newOTLPHTTPExporter(errCollector.URL+otlpTracesPath, nil, time.Second)
	if emptyErr := exp.ExportSpans(t.Context(), nil); emptyErr != nil {
		t.Fatalf("ExportSpans(nil) unexpected error: %v", emptyErr)
	}
	_ = exp.Shutdown(t.Context())
}

func TestFCQ005_CanonicalRejectionReason(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		input string
		want  string
	}{
		{input: domain.ReasonQuotaExceeded, want: RejectionReasonQuotaExceeded},
		{input: "quota_exceeded", want: RejectionReasonQuotaExceeded},
		{input: "quota exceeded", want: RejectionReasonQuotaExceeded},
		{input: "", want: RejectionReasonQuotaExceeded},
		{input: "   ", want: RejectionReasonQuotaExceeded},
		{input: domain.ReasonInvalidAmount, want: domain.ReasonInvalidAmount},
		{input: "ERR_INVALID_REQUESTED_AMOUNT", want: domain.ReasonInvalidAmount},
		{input: domain.ReasonConsumedOverflow, want: domain.ReasonConsumedOverflow},
		{input: "CONSUMED_AMOUNT_OVERFLOW", want: domain.ReasonConsumedOverflow},
		{input: domain.ReasonUnknownStatus, want: domain.ReasonUnknownStatus},
		{input: "unbounded-custom-reason", want: RejectionReasonOther},
	}

	for _, tc := range tests {
		if got := clampRejectionReason(tc.input); got != tc.want {
			t.Errorf("clampRejectionReason(%q) = %q, want %q", tc.input, got, tc.want)
		}
	}

	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	m.RecordIngest429Rejection("")
	m.RecordIngest429Rejection("quota_exceeded")
	m.RecordIngest429Rejection("quota exceeded")
	m.RecordIngest429Rejection(domain.ReasonQuotaExceeded)
	if got := gatherMetricValue(t, reg, "lateledger_grpc_429_rejections_total", map[string]string{labelReason: RejectionReasonQuotaExceeded}); got != 4 {
		t.Fatalf("canonical %q count = %v, want 4", RejectionReasonQuotaExceeded, got)
	}
}
