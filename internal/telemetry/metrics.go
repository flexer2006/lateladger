package telemetry

import (
	"cmp"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/flexer2006/lateledger/internal/domain"
)

const (
	metricNamespace = "lateledger"

	subsystemGRPC      = "grpc"
	subsystemIngest    = "ingest"
	subsystemRedis     = "redis"
	subsystemAdmission = "admission"
	subsystemKafka     = "kafka"
	subsystemCloser    = "closer"

	metricRequestsTotal          = "requests_total"
	metricRequestDurationSeconds = "request_duration_seconds"
	metric429RejectionsTotal     = "429_rejections_total"
	metricAdmittedEventsTotal    = "admitted_events_total"
	metricActiveStreams          = "active_streams"
	metricCircuitBreakerState    = "circuit_breaker_state"
	metricCircuitBreakerTrips    = "circuit_breaker_trips_total"
	metricFallbackTotal          = "fallback_total"
	metricDurationSeconds        = "duration_seconds"
	metricCurrentEpoch           = "current_epoch"
	metricProducedEventsTotal    = "produced_events_total"
	metricProduceDurationSeconds = "produce_duration_seconds"
	metricConsumedRecordsTotal   = "consumed_records_total"
	metricBatchDurationSeconds   = "batch_duration_seconds"
	metricDeduplicatedEvents     = "deduplicated_events_total"
	metricConsumerLag            = "consumer_lag"
	metricDLQEventsTotal         = "dlq_events_total"
	metricRewindsTotal           = "rewinds_total"
	metricWorkerQueueDepth       = "worker_queue_depth"
	metricEvalDurationSeconds    = "evaluation_duration_seconds"
	metricWindowsClosedTotal     = "windows_closed_total"
	metricRetriesTotal           = "retries_total"
	metricLateEventsTotal        = "late_events_total"
	metricWindowClosureLag       = "window_closure_lag_seconds"
	metricWindowDrainLagHigh     = "window_drain_lag_high"

	labelMethod    = "method"
	labelStatus    = "status"
	labelCode      = "code"
	labelReason    = "reason"
	labelResource  = "resource"
	labelMode      = "mode"
	labelTopic     = "topic"
	labelPartition = "partition"

	MethodIngestUsage  = "IngestUsage"
	MethodIngestStream = "IngestStream"

	GRPCStatusOK = "OK"
	GRPCCodeOK   = "0"

	AdmissionModeRedisLua         = "redis_lua"
	AdmissionModePostgresFallback = "postgres_fallback"

	FallbackReasonDegraded    = "degraded_fallback"
	FallbackReasonBreakerOpen = "breaker_open"

	ResourceRedis     = "redis"
	ResourcePostgres  = "postgres"
	ResourceRehydrate = "rehydrate"

	CircuitBreakerTripReasonConsecutiveTimeouts = "consecutive_timeouts"
	CircuitBreakerTripReasonThreshold           = "failure_threshold"

	KafkaStatusSuccess = "success"
	KafkaStatusError   = "error"

	DedupReasonRedelivery     = "redelivery"
	DedupReasonDuplicateEvent = "duplicate_event"

	LateEventStatusAdjusted = "adjusted"

	RejectionReasonQuotaExceeded    = domain.ReasonQuotaExceeded
	RejectionReasonInvalidAmount    = domain.ReasonInvalidAmount
	RejectionReasonConsumedOverflow = domain.ReasonConsumedOverflow
	RejectionReasonUnknownStatus    = domain.ReasonUnknownStatus
	RejectionReasonOther            = "other"
)

var (
	ingestLatencyBuckets = [...]float64{
		0.00025,
		0.0005,
		0.001,
		0.002,
		0.003,
		0.005,
		0.010,
		0.025,
		0.035,
		0.050,
		0.100,
		0.250,
		0.500,
		1.0,
		2.5,
		5.0,
	}

	admissionLatencyBuckets = [...]float64{
		0.0002, 0.0005, 0.001, 0.002, 0.005, 0.010, 0.025, 0.050, 0.100,
	}

	kafkaProducerLatencyBuckets = [...]float64{
		0.0005, 0.001, 0.002, 0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0, 2.0,
	}

	kafkaBatchLatencyBuckets = [...]float64{
		0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0, 2.5, 5.0,
	}
)

type epochTracker struct {
	gauge prometheus.Gauge
	max   atomic.Int64
	mu    sync.Mutex
}

func newEpochTracker(g prometheus.Gauge) *epochTracker {
	t := new(epochTracker{gauge: g})
	t.max.Store(math.MinInt64)
	return t
}

func (t *epochTracker) setMax(epoch int64) {
	if epoch <= t.max.Load() {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for {
		cur := t.max.Load()
		if epoch <= cur {
			return
		}
		if t.max.CompareAndSwap(cur, epoch) {
			t.gauge.Set(float64(epoch))
			return
		}
	}
}

func clampRejectionReason(reason string) string {
	normalized := cmp.Or(strings.TrimSpace(reason), RejectionReasonQuotaExceeded)
	switch normalized {
	case RejectionReasonQuotaExceeded, "quota_exceeded", "quota exceeded":
		return RejectionReasonQuotaExceeded
	case RejectionReasonInvalidAmount, "ERR_INVALID_REQUESTED_AMOUNT":
		return RejectionReasonInvalidAmount
	case RejectionReasonConsumedOverflow, "CONSUMED_AMOUNT_OVERFLOW":
		return RejectionReasonConsumedOverflow
	case RejectionReasonUnknownStatus:
		return RejectionReasonUnknownStatus
	default:
		return RejectionReasonOther
	}
}

type Metrics struct {
	ActiveStreams, WindowClosureLagSeconds                  prometheus.Gauge
	CloserEvaluationDurationSeconds                         prometheus.Histogram
	CloserWindowsClosedTotal, CloserRetriesTotal            prometheus.Counter
	CloserDrainLagHighTotal                                 prometheus.Counter
	admittedIngestUsage, admittedIngestStream               prometheus.Counter
	ingestReqUsageOK, ingestReqStreamOK                     prometheus.Counter
	ingest429QuotaExceeded, ingest429Other                  prometheus.Counter
	cbTripConsecutiveTimeouts, cbTripThreshold              prometheus.Counter
	admissionFallbackDegraded, admissionFallbackBreakerOpen prometheus.Counter
	dedupRedelivery, dedupDuplicate, lateAdjusted           prometheus.Counter
	ingestDurUsageOK, ingestDurStreamOK                     prometheus.Observer
	admissionDurationRedisLua, admissionDurationPGFallback  prometheus.Observer
	circuitBreakerStateRedis                                prometheus.Gauge

	IngestRequestsTotal, Ingest429RejectionsTotal           *prometheus.CounterVec
	AdmittedEventsTotal, CircuitBreakerTripsTotal           *prometheus.CounterVec
	AdmissionFallbackTotal, KafkaProducedEventsTotal        *prometheus.CounterVec
	KafkaConsumedRecordsTotal, KafkaDeduplicatedEventsTotal *prometheus.CounterVec
	KafkaDLQEventsTotal, KafkaRewindsTotal, LateEventsTotal *prometheus.CounterVec
	IngestDurationSeconds, AdmissionDurationSeconds         *prometheus.HistogramVec
	KafkaProduceDurationSeconds, KafkaBatchDurationSeconds  *prometheus.HistogramVec
	CircuitBreakerState, AdmissionCurrentEpoch              *prometheus.GaugeVec
	KafkaConsumerLag, KafkaWorkerQueueDepth                 *prometheus.GaugeVec
	epochPostgres, epochRehydrate                           *epochTracker
	epochTrackers                                           sync.Map
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}

	factory := promauto.With(reg)
	ingest429 := prometheus.V2.NewCounterVec(prometheus.CounterVecOpts{
		Namespace: metricNamespace,
		Subsystem: subsystemGRPC,
		Name:      metric429RejectionsTotal,
		Help:      "Total count of gRPC 429 ResourceExhausted admissions rejected.",
		VariableLabels: prometheus.ConstrainedLabels{
			{Name: labelReason, Constraint: clampRejectionReason},
		},
	})
	reg.MustRegister(ingest429)

	m := new(Metrics{
		IngestRequestsTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemGRPC,
				Name:      metricRequestsTotal,
				Help:      "Total count of gRPC ingest requests processed.",
			},
			[]string{labelMethod, labelStatus, labelCode},
		),
		IngestDurationSeconds: factory.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemGRPC,
				Name:      metricRequestDurationSeconds,
				Help:      "Duration in seconds of gRPC ingest requests.",
				Buckets:   slices.Clone(ingestLatencyBuckets[:]),
			},
			[]string{labelMethod, labelStatus},
		),
		Ingest429RejectionsTotal: ingest429,
		AdmittedEventsTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemIngest,
				Name:      metricAdmittedEventsTotal,
				Help:      "Total count of admitted usage events by method.",
			},
			[]string{labelMethod},
		),
		ActiveStreams: factory.NewGauge(
			prometheus.GaugeOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemGRPC,
				Name:      metricActiveStreams,
				Help:      "Current count of active client-streaming connections.",
			},
		),

		CircuitBreakerState: factory.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemRedis,
				Name:      metricCircuitBreakerState,
				Help:      "Current state of the Redis circuit breaker (0=CLOSED, 1=HALF_OPEN, 2=OPEN/Degraded).",
			},
			[]string{labelResource},
		),
		CircuitBreakerTripsTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemRedis,
				Name:      metricCircuitBreakerTrips,
				Help:      "Total count of transitions to OPEN state in the Redis circuit breaker.",
			},
			[]string{labelReason},
		),
		AdmissionFallbackTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemAdmission,
				Name:      metricFallbackTotal,
				Help:      "Total count of admissions falling back to PostgreSQL pessimistic path.",
			},
			[]string{labelReason},
		),
		AdmissionDurationSeconds: factory.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemAdmission,
				Name:      metricDurationSeconds,
				Help:      "Duration in seconds of admission evaluations.",
				Buckets:   slices.Clone(admissionLatencyBuckets[:]),
			},
			[]string{labelMode},
		),
		AdmissionCurrentEpoch: factory.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemAdmission,
				Name:      metricCurrentEpoch,
				Help:      "Highest observed Monotonic Admission Epoch.",
			},
			[]string{labelResource},
		),

		KafkaProducedEventsTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemKafka,
				Name:      metricProducedEventsTotal,
				Help:      "Total count of usage events published to Kafka WAL.",
			},
			[]string{labelTopic, labelStatus},
		),
		KafkaProduceDurationSeconds: factory.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemKafka,
				Name:      metricProduceDurationSeconds,
				Help:      "Duration in seconds of synchronous Kafka produce calls.",
				Buckets:   slices.Clone(kafkaProducerLatencyBuckets[:]),
			},
			[]string{labelTopic},
		),
		KafkaConsumedRecordsTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemKafka,
				Name:      metricConsumedRecordsTotal,
				Help:      "Total count of records read by Kafka consumer.",
			},
			[]string{labelTopic, labelPartition},
		),
		KafkaBatchDurationSeconds: factory.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemKafka,
				Name:      metricBatchDurationSeconds,
				Help:      "Duration in seconds of Kafka partition batch processing and DB commit.",
				Buckets:   slices.Clone(kafkaBatchLatencyBuckets[:]),
			},
			[]string{labelTopic},
		),
		KafkaDeduplicatedEventsTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemKafka,
				Name:      metricDeduplicatedEvents,
				Help:      "Total count of events deduplicated via consumer inbox (INV-06).",
			},
			[]string{labelReason},
		),
		KafkaConsumerLag: factory.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemKafka,
				Name:      metricConsumerLag,
				Help:      "Current Kafka consumer lag in records.",
			},
			[]string{labelTopic, labelPartition},
		),
		KafkaDLQEventsTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemKafka,
				Name:      metricDLQEventsTotal,
				Help:      "Total count of Kafka consumer records routed to DLQ.",
			},
			[]string{labelTopic, labelReason},
		),
		KafkaRewindsTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemKafka,
				Name:      metricRewindsTotal,
				Help:      "Total count of Kafka partition cursor rewinds on batch failure.",
			},
			[]string{labelTopic, labelPartition},
		),
		KafkaWorkerQueueDepth: factory.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemKafka,
				Name:      metricWorkerQueueDepth,
				Help:      "Current queued partition batches awaiting worker execution.",
			},
			[]string{labelTopic},
		),

		CloserEvaluationDurationSeconds: factory.NewHistogram(
			prometheus.HistogramOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemCloser,
				Name:      metricEvalDurationSeconds,
				Help:      "Duration in seconds of window closer evaluation cycles.",
				Buckets:   slices.Clone(prometheus.DefBuckets),
			},
		),
		CloserWindowsClosedTotal: factory.NewCounter(
			prometheus.CounterOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemCloser,
				Name:      metricWindowsClosedTotal,
				Help:      "Total number of billing windows successfully closed and sealed.",
			},
		),
		CloserRetriesTotal: factory.NewCounter(
			prometheus.CounterOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemCloser,
				Name:      metricRetriesTotal,
				Help:      "Total number of window closure retries due to serialization conflicts.",
			},
		),
		LateEventsTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemCloser,
				Name:      metricLateEventsTotal,
				Help:      "Total count of late events converted into late adjustments (INV-09).",
			},
			[]string{labelStatus},
		),
		WindowClosureLagSeconds: factory.NewGauge(
			prometheus.GaugeOpts{
				Namespace: metricNamespace,
				Subsystem: subsystemCloser,
				Name:      metricWindowClosureLag,
				Help:      "Delay in seconds between window end time and current evaluation time.",
			},
		),
		CloserDrainLagHighTotal: factory.NewCounter(
			prometheus.CounterOpts{
				Namespace: metricNamespace,
				Name:      metricWindowDrainLagHigh,
				Help:      "Total count of window closer cycles blocked past 2x grace period due to high consumer lag.",
			},
		),
	})

	m.admittedIngestUsage = m.AdmittedEventsTotal.WithLabelValues(MethodIngestUsage)
	m.admittedIngestStream = m.AdmittedEventsTotal.WithLabelValues(MethodIngestStream)
	m.ingestReqUsageOK = m.IngestRequestsTotal.WithLabelValues(MethodIngestUsage, GRPCStatusOK, GRPCCodeOK)
	m.ingestReqStreamOK = m.IngestRequestsTotal.WithLabelValues(MethodIngestStream, GRPCStatusOK, GRPCCodeOK)
	m.ingestDurUsageOK = m.IngestDurationSeconds.WithLabelValues(MethodIngestUsage, GRPCStatusOK)
	m.ingestDurStreamOK = m.IngestDurationSeconds.WithLabelValues(MethodIngestStream, GRPCStatusOK)
	m.ingest429QuotaExceeded = m.Ingest429RejectionsTotal.WithLabelValues(RejectionReasonQuotaExceeded)
	m.ingest429Other = m.Ingest429RejectionsTotal.WithLabelValues(RejectionReasonOther)
	m.circuitBreakerStateRedis = m.CircuitBreakerState.WithLabelValues(ResourceRedis)
	m.cbTripConsecutiveTimeouts = m.CircuitBreakerTripsTotal.WithLabelValues(CircuitBreakerTripReasonConsecutiveTimeouts)
	m.cbTripThreshold = m.CircuitBreakerTripsTotal.WithLabelValues(CircuitBreakerTripReasonThreshold)
	m.admissionFallbackDegraded = m.AdmissionFallbackTotal.WithLabelValues(FallbackReasonDegraded)
	m.admissionFallbackBreakerOpen = m.AdmissionFallbackTotal.WithLabelValues(FallbackReasonBreakerOpen)
	m.admissionDurationRedisLua = m.AdmissionDurationSeconds.WithLabelValues(AdmissionModeRedisLua)
	m.admissionDurationPGFallback = m.AdmissionDurationSeconds.WithLabelValues(AdmissionModePostgresFallback)
	m.dedupRedelivery = m.KafkaDeduplicatedEventsTotal.WithLabelValues(DedupReasonRedelivery)
	m.dedupDuplicate = m.KafkaDeduplicatedEventsTotal.WithLabelValues(DedupReasonDuplicateEvent)
	m.lateAdjusted = m.LateEventsTotal.WithLabelValues(LateEventStatusAdjusted)
	m.epochPostgres = newEpochTracker(m.AdmissionCurrentEpoch.WithLabelValues(ResourcePostgres))
	m.epochRehydrate = newEpochTracker(m.AdmissionCurrentEpoch.WithLabelValues(ResourceRehydrate))

	return m
}

func (m *Metrics) epochTrackerFor(resource string) *epochTracker {
	switch resource {
	case ResourcePostgres:
		if m.epochPostgres != nil {
			return m.epochPostgres
		}
	case ResourceRehydrate:
		if m.epochRehydrate != nil {
			return m.epochRehydrate
		}
	}
	if v, ok := m.epochTrackers.Load(resource); ok {
		if tracker, valid := v.(*epochTracker); valid {
			return tracker
		}
	}
	candidate := newEpochTracker(m.AdmissionCurrentEpoch.WithLabelValues(resource))
	actual, _ := m.epochTrackers.LoadOrStore(resource, candidate)
	if tracker, valid := actual.(*epochTracker); valid {
		return tracker
	}
	return candidate
}

func (m *Metrics) RecordIngestRequest(method, statusLabel, code string, elapsed time.Duration) {
	if m == nil {
		return
	}
	if statusLabel == GRPCStatusOK && code == GRPCCodeOK {
		switch method {
		case MethodIngestUsage:
			if m.ingestReqUsageOK != nil && m.ingestDurUsageOK != nil {
				m.ingestReqUsageOK.Inc()
				m.ingestDurUsageOK.Observe(elapsed.Seconds())
				return
			}
		case MethodIngestStream:
			if m.ingestReqStreamOK != nil && m.ingestDurStreamOK != nil {
				m.ingestReqStreamOK.Inc()
				m.ingestDurStreamOK.Observe(elapsed.Seconds())
				return
			}
		}
	}
	if m.IngestRequestsTotal != nil {
		m.IngestRequestsTotal.WithLabelValues(method, statusLabel, code).Inc()
	}
	if m.IngestDurationSeconds != nil {
		m.IngestDurationSeconds.WithLabelValues(method, statusLabel).Observe(elapsed.Seconds())
	}
}

func (m *Metrics) RecordIngest429Rejection(reason string) {
	if m == nil {
		return
	}
	clamped := clampRejectionReason(reason)
	switch clamped {
	case RejectionReasonQuotaExceeded:
		if m.ingest429QuotaExceeded != nil {
			m.ingest429QuotaExceeded.Inc()
			return
		}
	case RejectionReasonOther:
		if m.ingest429Other != nil {
			m.ingest429Other.Inc()
			return
		}
	}
	if m.Ingest429RejectionsTotal != nil {
		m.Ingest429RejectionsTotal.WithLabelValues(clamped).Inc()
	}
}

func (m *Metrics) RecordAdmittedEvent(method string) {
	if m == nil {
		return
	}
	switch method {
	case MethodIngestUsage:
		if m.admittedIngestUsage != nil {
			m.admittedIngestUsage.Inc()
			return
		}
	case MethodIngestStream:
		if m.admittedIngestStream != nil {
			m.admittedIngestStream.Inc()
			return
		}
	}
	if m.AdmittedEventsTotal != nil {
		m.AdmittedEventsTotal.WithLabelValues(method).Inc()
	}
}

func (m *Metrics) IncActiveStreams() {
	if m != nil && m.ActiveStreams != nil {
		m.ActiveStreams.Inc()
	}
}

func (m *Metrics) DecActiveStreams() {
	if m != nil && m.ActiveStreams != nil {
		m.ActiveStreams.Dec()
	}
}

func (m *Metrics) SetCircuitBreakerState(resource string, state int) {
	if m == nil {
		return
	}
	if resource == ResourceRedis && m.circuitBreakerStateRedis != nil {
		m.circuitBreakerStateRedis.Set(float64(state))
		return
	}
	if m.CircuitBreakerState != nil {
		m.CircuitBreakerState.WithLabelValues(resource).Set(float64(state))
	}
}

func (m *Metrics) RecordCircuitBreakerTrip(reason string) {
	if m == nil {
		return
	}
	switch reason {
	case CircuitBreakerTripReasonConsecutiveTimeouts:
		if m.cbTripConsecutiveTimeouts != nil {
			m.cbTripConsecutiveTimeouts.Inc()
			return
		}
	case CircuitBreakerTripReasonThreshold:
		if m.cbTripThreshold != nil {
			m.cbTripThreshold.Inc()
			return
		}
	}
	if m.CircuitBreakerTripsTotal != nil {
		m.CircuitBreakerTripsTotal.WithLabelValues(reason).Inc()
	}
}

func (m *Metrics) RecordAdmissionFallback(reason string) {
	if m == nil {
		return
	}
	switch reason {
	case FallbackReasonDegraded:
		if m.admissionFallbackDegraded != nil {
			m.admissionFallbackDegraded.Inc()
			return
		}
	case FallbackReasonBreakerOpen:
		if m.admissionFallbackBreakerOpen != nil {
			m.admissionFallbackBreakerOpen.Inc()
			return
		}
	}
	if m.AdmissionFallbackTotal != nil {
		m.AdmissionFallbackTotal.WithLabelValues(reason).Inc()
	}
}

func (m *Metrics) SetAdmissionCurrentEpoch(resource string, epoch int64) {
	if m == nil || m.AdmissionCurrentEpoch == nil {
		return
	}
	m.epochTrackerFor(resource).setMax(epoch)
}

func (m *Metrics) ObserveAdmissionDuration(mode string, elapsed time.Duration) {
	if m == nil {
		return
	}
	switch mode {
	case AdmissionModeRedisLua:
		if m.admissionDurationRedisLua != nil {
			m.admissionDurationRedisLua.Observe(elapsed.Seconds())
			return
		}
	case AdmissionModePostgresFallback:
		if m.admissionDurationPGFallback != nil {
			m.admissionDurationPGFallback.Observe(elapsed.Seconds())
			return
		}
	}
	if m.AdmissionDurationSeconds != nil {
		m.AdmissionDurationSeconds.WithLabelValues(mode).Observe(elapsed.Seconds())
	}
}

func (m *Metrics) RecordKafkaProduce(topic string, elapsed time.Duration, err error) {
	if m == nil {
		return
	}
	if m.KafkaProduceDurationSeconds != nil {
		m.KafkaProduceDurationSeconds.WithLabelValues(topic).Observe(elapsed.Seconds())
	}
	if m.KafkaProducedEventsTotal != nil {
		status := KafkaStatusSuccess
		if err != nil {
			status = KafkaStatusError
		}
		m.KafkaProducedEventsTotal.WithLabelValues(topic, status).Inc()
	}
}

func (m *Metrics) RecordInboxBatch(topic string, partition int32, elapsed time.Duration, consumed, redeliveries, duplicates, lateAdjusted int) {
	if m == nil {
		return
	}
	if m.KafkaBatchDurationSeconds != nil {
		m.KafkaBatchDurationSeconds.WithLabelValues(topic).Observe(elapsed.Seconds())
	}
	if consumed > 0 && m.KafkaConsumedRecordsTotal != nil {
		m.KafkaConsumedRecordsTotal.WithLabelValues(topic, strconv.Itoa(int(partition))).Add(float64(consumed))
	}
	if redeliveries > 0 {
		if m.dedupRedelivery != nil {
			m.dedupRedelivery.Add(float64(redeliveries))
		} else if m.KafkaDeduplicatedEventsTotal != nil {
			m.KafkaDeduplicatedEventsTotal.WithLabelValues(DedupReasonRedelivery).Add(float64(redeliveries))
		}
	}
	if duplicates > 0 {
		if m.dedupDuplicate != nil {
			m.dedupDuplicate.Add(float64(duplicates))
		} else if m.KafkaDeduplicatedEventsTotal != nil {
			m.KafkaDeduplicatedEventsTotal.WithLabelValues(DedupReasonDuplicateEvent).Add(float64(duplicates))
		}
	}
	if lateAdjusted > 0 {
		if m.lateAdjusted != nil {
			m.lateAdjusted.Add(float64(lateAdjusted))
		} else if m.LateEventsTotal != nil {
			m.LateEventsTotal.WithLabelValues(LateEventStatusAdjusted).Add(float64(lateAdjusted))
		}
	}
}

func (m *Metrics) SetKafkaConsumerLag(topic string, partition string, lag int64) {
	if m != nil && m.KafkaConsumerLag != nil {
		m.KafkaConsumerLag.WithLabelValues(topic, partition).Set(float64(lag))
	}
}

func (m *Metrics) ObserveCloserEvaluation(elapsed time.Duration) {
	if m != nil && m.CloserEvaluationDurationSeconds != nil {
		m.CloserEvaluationDurationSeconds.Observe(elapsed.Seconds())
	}
}

func (m *Metrics) IncCloserWindowsClosed() {
	if m != nil && m.CloserWindowsClosedTotal != nil {
		m.CloserWindowsClosedTotal.Inc()
	}
}

func (m *Metrics) IncCloserRetries() {
	if m != nil && m.CloserRetriesTotal != nil {
		m.CloserRetriesTotal.Inc()
	}
}

func (m *Metrics) SetWindowClosureLag(lag time.Duration) {
	if m != nil && m.WindowClosureLagSeconds != nil {
		m.WindowClosureLagSeconds.Set(lag.Seconds())
	}
}

func (m *Metrics) IncCloserDrainLagHigh() {
	if m != nil && m.CloserDrainLagHighTotal != nil {
		m.CloserDrainLagHighTotal.Inc()
	}
}

func (m *Metrics) IncKafkaDLQ(topic, reason string) {
	if m != nil && m.KafkaDLQEventsTotal != nil {
		m.KafkaDLQEventsTotal.WithLabelValues(topic, reason).Inc()
	}
}

func (m *Metrics) IncKafkaRewind(topic, partition string) {
	if m != nil && m.KafkaRewindsTotal != nil {
		m.KafkaRewindsTotal.WithLabelValues(topic, partition).Inc()
	}
}

func (m *Metrics) SetKafkaWorkerQueueDepth(topic string, depth int) {
	if m != nil && m.KafkaWorkerQueueDepth != nil {
		m.KafkaWorkerQueueDepth.WithLabelValues(topic).Set(float64(depth))
	}
}
