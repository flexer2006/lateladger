//go:build integration

package e2e

import (
	"fmt"
	"testing"
	"time"
	"uuid"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/internal/domain"
	grpcservice "github.com/flexer2006/lateledger/internal/grpc"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	benchQuotaLimit          = testutil.MicroUnit(1_000_000_000_000_000)
	benchMeterID             = "meter-synth-bench"
	benchConsumerGroup       = "grp-synth-bench"
	benchDeltaSmall          = int64(100)
	benchDeltaMedium         = int64(1000)
	benchStreamBatchItems    = 10
	benchInboxBatchSize      = 10
	benchWindowCloseEvents   = 5
	benchCBFailureThreshold  = 3
	benchCBResetTimeout      = time.Second
	benchAdmissionTimeout    = 500 * time.Millisecond
	benchFallbackTimeout     = time.Second
	benchFallbackCBThreshold = 1
	benchEventAgeOffset      = time.Minute
	benchWindowSpan          = time.Hour
	benchWindowWatermarkSpan = 2 * time.Hour
	benchPartitionZero       = int32(0)
	benchFencingTokenOne     = int64(1)
)

func BenchmarkE2E_Admission_RedisHotPath(b *testing.B) {
	h := testutil.NewTestHarness(b)
	ctx := b.Context()
	fx := testutil.SeedAccountAndRehydrate(b, h, testutil.SeedOpts{
		TenantID:     "tenant-synth-bench-hotpath",
		AccountID:    "acct-synth-bench-hotpath",
		MeterID:      benchMeterID,
		QuotaLimit:   benchQuotaLimit,
		AllowOverage: true,
	})

	b.ReportAllocs()
	for b.Loop() {
		res, err := h.Admission.AdmitEvent(ctx, fx.TenantUUID, fx.AccountID, fx.MeterID, 1)
		if err != nil || !res.Admitted {
			b.Fatalf("AdmitEvent failed: res=%+v, err=%v", res, err)
		}
	}
}

func BenchmarkE2E_Admission_PostgresFallback(b *testing.B) {
	h := testutil.NewTestHarness(b)
	ctx := b.Context()
	fx := testutil.SeedAccount(b, h, testutil.SeedOpts{
		TenantID:     "tenant-synth-bench-pgfallback",
		AccountID:    "acct-synth-bench-pgfallback",
		MeterID:      benchMeterID,
		QuotaLimit:   benchQuotaLimit,
		AllowOverage: true,
	})

	cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
		FailureThreshold: benchFallbackCBThreshold,
		ResetTimeout:     time.Hour,
	})
	cb.Trip()
	engine := admission.NewEngine(nil, h.Repo, cb, admission.EngineConfig{
		Timeout: benchFallbackTimeout,
	})

	b.ReportAllocs()
	for b.Loop() {
		res, err := engine.AdmitEvent(ctx, fx.TenantUUID, fx.AccountID, fx.MeterID, 1)
		if err != nil || !res.Admitted {
			b.Fatalf("fallback AdmitEvent failed: res=%+v, err=%v", res, err)
		}
	}
}

func startBenchmarkIngestServer(
	b *testing.B,
	h *testutil.TestHarness,
	topicPrefix string,
) (*testutil.GRPCServerHandle, *timestamppb.Timestamp) {
	b.Helper()

	_, producer := testutil.NewLiveProducer(b, topicPrefix)
	cb := admission.NewCircuitBreaker(admission.CircuitBreakerConfig{
		FailureThreshold: benchCBFailureThreshold,
		ResetTimeout:     benchCBResetTimeout,
	})
	admEngine := admission.NewEngine(h.RedisClient, h.Repo, cb, admission.EngineConfig{
		Timeout: benchAdmissionTimeout,
	})
	handler := grpcservice.NewIngestHandler(admEngine, producer, h.Repo, testutil.NewIdempotencyAdapter(admEngine), zap.NewNop())
	srv := testutil.StartGRPCServer(b, handler)
	eventTime := timestamppb.New(time.Now().UTC().Add(-benchEventAgeOffset))
	return srv, eventTime
}

func BenchmarkE2E_IngestUsageUnary(b *testing.B) {
	h := testutil.NewTestHarness(b)
	ctx := b.Context()
	fx := testutil.SeedAccountAndRehydrate(b, h, testutil.SeedOpts{
		TenantID:     "tenant-synth-bench-unary",
		AccountID:    "acct-synth-bench-unary",
		MeterID:      benchMeterID,
		QuotaLimit:   benchQuotaLimit,
		AllowOverage: true,
	})

	srv, eventTime := startBenchmarkIngestServer(b, h, "topic-synth-bench-unary")
	req := new(ingestv1.IngestUsageRequest{
		TenantId:   fx.TenantUUID.String(),
		AccountId:  fx.AccountID,
		MeterId:    fx.MeterID,
		DeltaMicro: benchDeltaMedium,
		EventTime:  eventTime,
	})

	var iter int64
	b.ReportAllocs()
	for b.Loop() {
		iter++
		req.IdempotencyKey = fmt.Sprintf("idem-synth-bench-unary-%d", iter)
		resp, callErr := srv.Client.IngestUsage(ctx, req)
		if callErr != nil || !resp.GetAdmitted() {
			b.Fatalf("IngestUsage failed: resp=%+v, err=%v", resp, callErr)
		}
	}
}

func BenchmarkE2E_IngestStream(b *testing.B) {
	h := testutil.NewTestHarness(b)
	ctx := b.Context()
	fx := testutil.SeedAccountAndRehydrate(b, h, testutil.SeedOpts{
		TenantID:     "tenant-synth-bench-stream",
		AccountID:    "acct-synth-bench-stream",
		MeterID:      benchMeterID,
		QuotaLimit:   benchQuotaLimit,
		AllowOverage: true,
	})

	srv, eventTime := startBenchmarkIngestServer(b, h, "topic-synth-bench-stream")

	var seq int64
	b.ReportAllocs()
	for b.Loop() {
		stream, openErr := srv.Client.IngestStream(ctx)
		if openErr != nil {
			b.Fatalf("IngestStream failed: %v", openErr)
		}
		for range benchStreamBatchItems {
			seq++
			if sendErr := stream.Send(new(ingestv1.IngestStreamRequest{
				TenantId:       fx.TenantUUID.String(),
				AccountId:      fx.AccountID,
				MeterId:        fx.MeterID,
				IdempotencyKey: fmt.Sprintf("idem-synth-bench-stream-%d", seq),
				DeltaMicro:     benchDeltaMedium,
				EventTime:      eventTime,
			})); sendErr != nil {
				b.Fatalf("stream.Send failed: %v", sendErr)
			}
		}
		summary, recvErr := stream.CloseAndRecv()
		if recvErr != nil || summary.GetAdmittedCount() != benchStreamBatchItems {
			b.Fatalf("CloseAndRecv failed: summary=%+v, err=%v", summary, recvErr)
		}
	}
}

func BenchmarkE2E_BatchConsumerInbox(b *testing.B) {
	h := testutil.NewTestHarness(b)
	ctx := b.Context()
	fx := testutil.SeedAccount(b, h, testutil.SeedOpts{
		TenantID:     "tenant-synth-bench-consumer",
		AccountID:    "acct-synth-bench-consumer",
		MeterID:      benchMeterID,
		QuotaLimit:   benchQuotaLimit,
		AllowOverage: true,
	})

	now := testutil.SynthEpoch
	windowID := testutil.CreateBillingWindow(ctx, b, h.Repo, testutil.WindowOpts{
		TenantUUID:    fx.TenantUUID,
		WindowID:      "win-synth-bench-consumer",
		MeterID:       fx.MeterID,
		StartTime:     now.Add(-benchWindowSpan),
		EndTime:       now.Add(benchWindowSpan),
		WatermarkTime: now.Add(benchWindowWatermarkSpan),
	})

	codec := kafka.NewJSONCodec()
	proc := kafka.NewBatchProcessor(h.Repo, codec, benchConsumerGroup, testutil.DefaultUsageTopic)
	proc.SetPartitionFencingToken(benchPartitionZero, benchFencingTokenOne)

	var seq int64
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		records := make([]*kgo.Record, benchInboxBatchSize)
		for j := range benchInboxBatchSize {
			seq++
			ev := new(domain.UsageEvent{
				EventID:        uuid.NewV7().String(),
				TenantID:       fx.TenantUUID,
				AccountID:      fx.AccountID,
				MeterID:        fx.MeterID,
				Amount:         benchDeltaSmall,
				IdempotencyKey: fmt.Sprintf("idem-synth-bench-inbox-%d", seq),
				EventTime:      now,
				ArrivalTime:    now,
				TargetWindowID: windowID,
				Status:         domain.UsageEventStatusAccepted,
				CreatedAt:      now,
			})
			payload, err := codec.Encode(ev)
			if err != nil {
				b.Fatalf("Encode failed: %v", err)
			}
			records[j] = new(kgo.Record{
				Topic:     testutil.DefaultUsageTopic,
				Partition: benchPartitionZero,
				Offset:    seq,
				Key:       []byte(fx.AccountID),
				Value:     payload,
			})
		}
		b.StartTimer()

		if err := proc.ProcessPartitionBatch(ctx, benchPartitionZero, records); err != nil {
			b.Fatalf("ProcessPartitionBatch failed: %v", err)
		}
	}
}

func BenchmarkE2E_WindowCloseSerializable(b *testing.B) {
	h := testutil.NewTestHarness(b)
	ctx := b.Context()
	fx := testutil.SeedAccount(b, h, testutil.SeedOpts{
		TenantID:     "tenant-synth-bench-close",
		AccountID:    "acct-synth-bench-close",
		MeterID:      benchMeterID,
		QuotaLimit:   benchQuotaLimit,
		AllowOverage: true,
	})

	baseTime := testutil.SynthEpoch
	var iter int64

	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		iter++
		winStart := baseTime.Add(time.Duration(iter) * benchWindowSpan)
		winEnd := winStart.Add(benchWindowSpan)
		windowID := testutil.CreateBillingWindow(ctx, b, h.Repo, testutil.WindowOpts{
			TenantUUID: fx.TenantUUID,
			WindowID:   fmt.Sprintf("win-synth-bench-close-%d", iter),
			MeterID:    fx.MeterID,
			StartTime:  winStart,
			EndTime:    winEnd,
		})
		for j := range benchWindowCloseEvents {
			evTime := winStart.Add(time.Duration(j+1) * time.Minute)
			if err := h.Repo.RecordUsageEvent(ctx, nil, new(domain.UsageEvent{
				EventID:        uuid.NewV7().String(),
				TenantID:       fx.TenantUUID,
				AccountID:      fx.AccountID,
				MeterID:        fx.MeterID,
				Amount:         benchDeltaMedium,
				IdempotencyKey: fmt.Sprintf("idem-synth-bench-close-%d-%d", iter, j),
				EventTime:      evTime,
				ArrivalTime:    evTime,
				TargetWindowID: windowID,
				Status:         domain.UsageEventStatusAccepted,
				CreatedAt:      evTime,
			})); err != nil {
				b.Fatalf("RecordUsageEvent failed: %v", err)
			}
		}
		b.StartTimer()

		snaps, err := h.Repo.CloseWindowSerializable(ctx, fx.TenantUUID, windowID)
		if err != nil || len(snaps) == 0 {
			b.Fatalf("CloseWindowSerializable failed: snaps=%d, err=%v", len(snaps), err)
		}
	}
}
