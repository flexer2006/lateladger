//go:build integration

package invariants

import (
	"context"
	"testing"
	"time"
	"uuid"

	"go.uber.org/zap"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/admission"
	grpcservice "github.com/flexer2006/lateledger/internal/grpc"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	invDrainTimeout = 10 * time.Second
	invDrainPoll    = 15 * time.Millisecond
)

type prodPipeline struct {
	Producer *kafka.FranzProducer
	Handler  *grpcservice.IngestHandler
	Server   *testutil.GRPCServerHandle
	Topic    string
}

func startProdPipeline(t *testing.T, h *testutil.TestHarness, prefix string) *prodPipeline {
	t.Helper()

	topic, producer := testutil.NewLiveProducer(t, prefix)
	handler := grpcservice.NewIngestHandler(
		h.Admission,
		producer,
		h.Repo,
		testutil.NewIdempotencyAdapter(h.Admission),
		zap.NewNop(),
	)
	srv := testutil.StartGRPCServer(t, handler)

	return new(prodPipeline{
		Topic:    topic,
		Producer: producer,
		Handler:  handler,
		Server:   srv,
	})
}

func startProdPipelineWithEngine(
	t *testing.T,
	h *testutil.TestHarness,
	prefix string,
	engine *admission.RedisEngine,
	prod grpcservice.UsageEventProducer,
) *prodPipeline {
	t.Helper()

	var topic string
	if prod == nil {
		topic, prod = testutil.NewLiveProducer(t, prefix)
	}
	handler := grpcservice.NewIngestHandler(
		engine,
		prod,
		h.Repo,
		testutil.NewIdempotencyAdapter(engine),
		zap.NewNop(),
	)
	srv := testutil.StartGRPCServer(t, handler)

	return new(prodPipeline{
		Topic:   topic,
		Handler: handler,
		Server:  srv,
	})
}

func startProdPipelineWithConsumer(
	ctx context.Context,
	t *testing.T,
	h *testutil.TestHarness,
	prefix string,
) (*prodPipeline, string, func()) {
	t.Helper()

	p := startProdPipeline(t, h, prefix) //nolint:contextcheck // startProdPipeline manages lifecycle via t.Context() and t.Cleanup.
	group := testutil.NextSyntheticID("grp-synth-" + prefix)
	stop := testutil.StartLiveConsumer(ctx, t, h.Repo, p.Topic, group, kafka.ConsumerConfig{})
	return p, group, stop
}

func newUsageRequest(
	fx testutil.SeedFixture,
	idemKey string,
	deltaMicro int64,
	eventTime time.Time,
) *ingestv1.IngestUsageRequest {
	return new(ingestv1.IngestUsageRequest{
		TenantId:       fx.TenantUUID.String(),
		AccountId:      fx.AccountID,
		MeterId:        fx.MeterID,
		IdempotencyKey: idemKey,
		DeltaMicro:     deltaMicro,
		EventTime:      timestamppb.New(eventTime),
	})
}

func waitForDrainedConsumedUnits(
	ctx context.Context,
	t *testing.T,
	h *testutil.TestHarness,
	fx testutil.SeedFixture,
	errCode string,
	expectedEvents int,
	expectedConsumed testutil.MicroUnit,
) {
	t.Helper()

	testutil.Eventually(t, invDrainTimeout, invDrainPoll, func() bool {
		cnt, cntErr := testutil.CountUsageEventsByTenant(ctx, h.Repo, fx.TenantUUID)
		if cntErr != nil || cnt < expectedEvents {
			return false
		}
		sum, sumErr := h.Store.GetTotalConsumedUnits(ctx, fx.TenantID, fx.AccountID)
		return sumErr == nil && sum == expectedConsumed
	})

	cnt, cntErr := testutil.CountUsageEventsByTenant(ctx, h.Repo, fx.TenantUUID)
	if cntErr != nil {
		t.Fatalf("[%s] CountUsageEventsByTenant failed: %v", errCode, cntErr)
	}
	if cnt != expectedEvents {
		t.Fatalf("[%s] expected %d persisted events, got %d", errCode, expectedEvents, cnt)
	}

	finalConsumed, err := h.Store.GetTotalConsumedUnits(ctx, fx.TenantID, fx.AccountID)
	if err != nil {
		t.Fatalf("[%s] GetTotalConsumedUnits failed: %v", errCode, err)
	}
	if finalConsumed != expectedConsumed {
		t.Fatalf("[%s] final consumed units mismatch: expected %d, got %d", errCode, expectedConsumed, finalConsumed)
	}
}

func assertAdmissionCountsAndDrain(
	ctx context.Context,
	t *testing.T,
	h *testutil.TestHarness,
	fx testutil.SeedFixture,
	errCode string,
	admittedCount int,
	wantAdmitted int,
	rejectedCount int,
	wantRejected int,
	wantConsumed testutil.MicroUnit,
) {
	t.Helper()

	if admittedCount != wantAdmitted {
		t.Fatalf("[%s] expected %d admitted requests, got %d", errCode, wantAdmitted, admittedCount)
	}
	if rejectedCount != wantRejected {
		t.Fatalf("[%s] expected %d rejected requests, got %d", errCode, wantRejected, rejectedCount)
	}
	waitForDrainedConsumedUnits(ctx, t, h, fx, errCode, wantAdmitted, wantConsumed)
}

func closeWindowAndAssertMutationRejected(
	ctx context.Context,
	t *testing.T,
	h *testutil.TestHarness,
	tenantUUID uuid.UUID,
	windowID string,
	errCode string,
	sqlStmt string,
	expectedErrSubstring string,
	args ...any,
) {
	t.Helper()

	if _, err := h.Repo.CloseWindowSerializable(ctx, tenantUUID, windowID); err != nil {
		t.Fatalf("[%s] close window failed: %v", errCode, err)
	}
	if err := testutil.AssertClosedWindowMutationRejected(
		ctx, h.Repo, tenantUUID, sqlStmt, expectedErrSubstring, args...,
	); err != nil {
		t.Fatalf("[%s] %v", errCode, err)
	}
}
