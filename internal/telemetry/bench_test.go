package telemetry

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type hotPathCase struct {
	fn   func()
	name string
}

func hotPathCases(m *Metrics) []hotPathCase {
	return []hotPathCase{
		{
			name: "RecordAdmittedEvent_IngestUsage",
			fn:   func() { m.RecordAdmittedEvent(MethodIngestUsage) },
		},
		{
			name: "RecordAdmittedEvent_IngestStream",
			fn:   func() { m.RecordAdmittedEvent(MethodIngestStream) },
		},
		{
			name: "RecordIngestRequest_UsageOK",
			fn:   func() { m.RecordIngestRequest(MethodIngestUsage, GRPCStatusOK, GRPCCodeOK, time.Millisecond) },
		},
		{
			name: "RecordIngest429Rejection_QuotaExceeded",
			fn:   func() { m.RecordIngest429Rejection(RejectionReasonQuotaExceeded) },
		},
		{
			name: "RecordIngest429Rejection_ClampedOther",
			fn:   func() { m.RecordIngest429Rejection("synth-unlisted-reason") },
		},
		{
			name: "ObserveAdmissionDuration_RedisLua",
			fn:   func() { m.ObserveAdmissionDuration(AdmissionModeRedisLua, 500*time.Microsecond) },
		},
		{
			name: "ObserveAdmissionDuration_PostgresFallback",
			fn:   func() { m.ObserveAdmissionDuration(AdmissionModePostgresFallback, 5*time.Millisecond) },
		},
		{
			name: "RecordAdmissionFallback_Degraded",
			fn:   func() { m.RecordAdmissionFallback(FallbackReasonDegraded) },
		},
		{
			name: "SetAdmissionCurrentEpoch_Postgres",
			fn:   func() { m.SetAdmissionCurrentEpoch(ResourcePostgres, 42) },
		},
		{
			name: "SetCircuitBreakerState_Redis",
			fn:   func() { m.SetCircuitBreakerState(ResourceRedis, 0) },
		},
		{
			name: "RecordCircuitBreakerTrip_Threshold",
			fn:   func() { m.RecordCircuitBreakerTrip(CircuitBreakerTripReasonThreshold) },
		},
	}
}

func BenchmarkParseTraceParent(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if _, _, _, _, err := ParseTraceParent(synthTraceParent); err != nil {
			b.Fatalf("ParseTraceParent failed: %v", err)
		}
	}
}

func TestMetrics_HotPathZeroAllocs(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())

	for _, tc := range hotPathCases(m) {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(100, tc.fn)
			if allocs != 0 {
				t.Errorf("%s allocated %.2f allocs/op, want 0", tc.name, allocs)
			}
		})
	}
}

func BenchmarkMetrics_HotPath(b *testing.B) {
	m := NewMetrics(prometheus.NewRegistry())

	for _, bm := range hotPathCases(m) {
		b.Run(bm.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				bm.fn()
			}
		})
	}
}
