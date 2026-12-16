//go:build integration

package invariants

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/internal/telemetry"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	inv12QuotaFiftyMillion  = testutil.MicroUnit(50_000_000)
	inv12QuotaTenMillion    = testutil.MicroUnit(10_000_000)
	inv12QuotaHundredMil    = testutil.MicroUnit(100_000_000)
	inv12UnifiedUnits       = testutil.MicroUnit(25_000)
	inv12AutoGenUnits       = testutil.MicroUnit(10_000)
	inv12ConcurrentUnits    = testutil.MicroUnit(1_000)
	inv12ConcurrencyWorkers = 100
	inv12EventOffsetFifteen = 15 * time.Minute
	inv12W3CVersion         = "00"
	inv12W3CFlagsSampled    = "01"
	inv12TraceIDLen         = 32
	inv12SpanIDLen          = 16
)

func TestInvariant_INV12_UnifiedTraceIDAcrossAllLifecycleStages(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv12-01",
		AccountID:  "acct-synth-inv12-01",
		MeterID:    "meter-synth-inv12-01",
		QuotaLimit: inv12QuotaFiftyMillion,
	})

	startTime := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	windowID := testutil.CreateBillingWindow(ctx, t, h.Repo, testutil.WindowOpts{
		TenantUUID: fx.TenantUUID,
		WindowID:   "win-synth-inv12-01",
		MeterID:    fx.MeterID,
		StartTime:  startTime,
		EndTime:    startTime.Add(time.Hour),
	})

	p := startProdPipeline(t, h, "inv12-unified")

	ingressTraceParent := testutil.GenerateTraceParent()
	ingressTraceID, err := testutil.ExtractTraceID(ingressTraceParent)
	if err != nil {
		t.Fatalf("[%s] failed to extract ingress trace ID: %v", testutil.ErrCodeInv12TraceGap, err)
	}

	reqCtx := metadata.AppendToOutgoingContext(ctx, testutil.TraceParentHeader, ingressTraceParent)
	resp, err := p.Server.Client.IngestUsage(reqCtx, newUsageRequest(fx, "idem-synth-inv12-flow-01", int64(inv12UnifiedUnits), startTime.Add(inv12EventOffsetFifteen)))
	if err != nil || !resp.GetAdmitted() {
		t.Fatalf("[%s] IngestUsage failed: %v", testutil.ErrCodeInv12TraceGap, err)
	}

	records := testutil.PollKafkaRecords(ctx, t, p.Topic, 1)
	if len(records) != 1 {
		t.Fatalf("[%s] expected 1 message in Kafka WAL, got %d", testutil.ErrCodeInv12TraceGap, len(records))
	}

	var headerTP string
	for _, hdr := range records[0].Headers {
		if hdr.Key == testutil.TraceParentHeader {
			headerTP = string(hdr.Value)
			break
		}
	}
	if headerTP == "" {
		t.Fatalf("[%s] TRACE GAP in Stage 2: Kafka message missing traceparent header", testutil.ErrCodeInv12TraceGap)
	}

	kafkaTraceID, err := testutil.ExtractTraceID(headerTP)
	if err != nil || kafkaTraceID != ingressTraceID {
		t.Fatalf("[%s] TRACE GAP in Stage 2 (Kafka header): expected TraceID %s, got %s",
			testutil.ErrCodeInv12TraceGap, ingressTraceID, kafkaTraceID)
	}

	var kafkaEvent domain.UsageEvent
	if uErr := jsonv2.Unmarshal(records[0].Value, &kafkaEvent); uErr != nil {
		t.Fatalf("[%s] failed decoding Kafka payload: %v", testutil.ErrCodeInv12TraceGap, uErr)
	}
	payloadTraceID, err := testutil.ExtractTraceID(kafkaEvent.TraceContext)
	if err != nil || payloadTraceID != ingressTraceID {
		t.Fatalf("[%s] TRACE GAP in Stage 2 (Kafka payload): expected TraceID %s, got %s",
			testutil.ErrCodeInv12TraceGap, ingressTraceID, payloadTraceID)
	}

	testutil.StartLiveConsumer(ctx, t, h.Repo, p.Topic, "", kafka.ConsumerConfig{})
	waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv12TraceGap, 1, inv12UnifiedUnits)

	events, err := h.Store.GetEventsForAccount(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetEventsForAccount failed: %v", testutil.ErrCodeInv12TraceGap, err)
	}
	if len(events) != 1 {
		t.Fatalf("[%s] expected 1 event in PostgreSQL ledger, got %d", testutil.ErrCodeInv12TraceGap, len(events))
	}

	pgTraceID, err := testutil.ExtractTraceID(events[0].TraceParent)
	if err != nil || pgTraceID != ingressTraceID {
		t.Fatalf("[%s] TRACE GAP in Stage 3 (PostgreSQL row): expected TraceID %s, got %s",
			testutil.ErrCodeInv12TraceGap, ingressTraceID, pgTraceID)
	}

	snaps, err := h.Repo.CloseWindowSerializable(ctx, fx.TenantUUID, windowID)
	if err != nil || len(snaps) == 0 {
		t.Fatalf("[%s] close window failed: snaps=%d err=%v", testutil.ErrCodeInv12TraceGap, len(snaps), err)
	}
	if snaps[0].EventCount != 1 || snaps[0].TotalAmount != int64(inv12UnifiedUnits) {
		t.Fatalf("[%s] snapshot aggregation error: %+v", testutil.ErrCodeInv12TraceGap, snaps[0])
	}
}

func TestInvariant_INV12_AutoGenerateValidTraceParentIfMissing(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv12-02",
		AccountID:  "acct-synth-inv12-02",
		MeterID:    "meter-synth-inv12-02",
		QuotaLimit: inv12QuotaTenMillion,
	})
	p, _, _ := startProdPipelineWithConsumer(ctx, t, h, "inv12-autogen")

	resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, "idem-synth-inv12-missing-trace-01", int64(inv12AutoGenUnits), time.Now().UTC().Add(-time.Minute)))
	if err != nil || !resp.GetAdmitted() {
		t.Fatalf("[%s] IngestUsage failed: %v", testutil.ErrCodeInv12TraceGap, err)
	}

	records := testutil.PollKafkaRecords(ctx, t, p.Topic, 1)
	if len(records) != 1 {
		t.Fatalf("[%s] expected 1 message in Kafka, got %d", testutil.ErrCodeInv12TraceGap, len(records))
	}

	var headerTP string
	for _, hdr := range records[0].Headers {
		if hdr.Key == testutil.TraceParentHeader {
			headerTP = string(hdr.Value)
			break
		}
	}
	version, traceID, spanID, flags, err := telemetry.ParseTraceParent(headerTP)
	if err != nil {
		t.Fatalf("[%s] invalid auto-generated traceparent %q: %v", testutil.ErrCodeInv12TraceGap, headerTP, err)
	}
	if version != inv12W3CVersion || len(traceID) != inv12TraceIDLen || len(spanID) != inv12SpanIDLen || flags != inv12W3CFlagsSampled {
		t.Fatalf("[%s] unexpected W3C traceparent format %q", testutil.ErrCodeInv12TraceGap, headerTP)
	}

	waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv12TraceGap, 1, inv12AutoGenUnits)

	events, err := h.Store.GetEventsForAccount(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetEventsForAccount failed: %v", testutil.ErrCodeInv12TraceGap, err)
	}
	if len(events) != 1 || events[0].TraceParent != headerTP {
		t.Fatalf("[%s] PostgreSQL ledger row trace context mismatch: got %q, want %q",
			testutil.ErrCodeInv12TraceGap, events[0].TraceParent, headerTP)
	}
}

func TestInvariant_INV12_HighConcurrencyTraceUniqueness(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv12-03",
		AccountID:  "acct-synth-inv12-03",
		MeterID:    "meter-synth-inv12-03",
		QuotaLimit: inv12QuotaHundredMil,
	})
	p := startProdPipeline(t, h, "inv12-conc")
	now := time.Now().UTC().Add(-time.Minute)

	errorsList := make([]error, inv12ConcurrencyWorkers)
	testutil.RunConcurrent(inv12ConcurrencyWorkers, func(i int) {
		_, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(
			fx,
			fmt.Sprintf("idem-synth-inv12-conc-%03d", i),
			int64(inv12ConcurrentUnits),
			now,
		))
		errorsList[i] = err
	})

	for i := range inv12ConcurrencyWorkers {
		if errorsList[i] != nil {
			t.Fatalf("[%s] request %d failed: %v", testutil.ErrCodeInv12TraceGap, i, errorsList[i])
		}
	}

	records := testutil.PollKafkaRecords(ctx, t, p.Topic, inv12ConcurrencyWorkers)
	if len(records) != inv12ConcurrencyWorkers {
		t.Fatalf("[%s] expected %d Kafka records, got %d",
			testutil.ErrCodeInv12TraceGap, inv12ConcurrencyWorkers, len(records))
	}

	seen := make(map[string]bool, inv12ConcurrencyWorkers)
	for i, rec := range records {
		var headerTP string
		for _, hdr := range rec.Headers {
			if hdr.Key == testutil.TraceParentHeader {
				headerTP = string(hdr.Value)
				break
			}
		}
		tID, err := testutil.ExtractTraceID(headerTP)
		if err != nil || tID == "" {
			t.Fatalf("[%s] record %d invalid traceparent %q: %v", testutil.ErrCodeInv12TraceGap, i, headerTP, err)
		}
		if seen[tID] {
			t.Fatalf("[%s] VIOLATION: Duplicate TraceID collision detected: %s",
				testutil.ErrCodeInv12TraceGap, tID)
		}
		seen[tID] = true
	}

	if len(seen) != inv12ConcurrencyWorkers {
		t.Fatalf("[%s] expected %d unique TraceIDs, got %d",
			testutil.ErrCodeInv12TraceGap, inv12ConcurrencyWorkers, len(seen))
	}
}

func TestInvariant_INV12_W3CSpecComplianceValidation(t *testing.T) {
	t.Parallel()

	testCases := [...]struct {
		name, traceparent string
		expectValid       bool
	}{
		{
			name:        "valid_synthetic_traceparent",
			traceparent: testutil.SynthTraceParent,
			expectValid: true,
		},
		{
			name:        "valid_auto_generated_traceparent",
			traceparent: testutil.GenerateTraceParent(),
			expectValid: true,
		},
		{
			name:        "invalid_too_few_segments",
			traceparent: "00-0102030405060708090a0b0c0d0e0f10-0102030405060708",
			expectValid: false,
		},
		{
			name:        "invalid_short_trace_id",
			traceparent: "00-0102030405060708090a0b0c0d0e-0102030405060708-01",
			expectValid: false,
		},
		{
			name:        "invalid_short_span_id",
			traceparent: "00-0102030405060708090a0b0c0d0e0f10-01020304-01",
			expectValid: false,
		},
		{
			name:        "empty_string",
			traceparent: "",
			expectValid: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, traceID, spanID, _, err := telemetry.ParseTraceParent(tc.traceparent)
			if tc.expectValid {
				if err != nil {
					t.Fatalf("[%s] expected valid traceparent, got parse error: %v",
						testutil.ErrCodeInv12TraceGap, err)
				}
				if len(traceID) != inv12TraceIDLen || len(spanID) != inv12SpanIDLen {
					t.Fatalf("[%s] invalid segment lengths: traceID=%d, spanID=%d",
						testutil.ErrCodeInv12TraceGap, len(traceID), len(spanID))
				}
			} else if err == nil {
				t.Fatalf("[%s] expected invalid traceparent to fail parsing: %s",
					testutil.ErrCodeInv12TraceGap, tc.traceparent)
			}
		})
	}
}
