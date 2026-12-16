//go:build integration

package invariants

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	grpcservice "github.com/flexer2006/lateledger/internal/grpc"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	inv11QuotaFiftyMillion = testutil.MicroUnit(50_000_000)
	inv11QuotaHundredMil   = testutil.MicroUnit(100_000_000)
	inv11SmallDelta        = int64(100)
	inv11DrainDelta        = int64(10_000)
	inv11LossDelta         = int64(2_000)
	inv11RejectedAttempts  = 10
	inv11InFlightCount     = 20
	inv11TotalLossAttempts = 50
	inv11TriggerStopIdx    = 25
	inv11RejectTimeout     = 500 * time.Millisecond
	inv11ArrivalTimeout    = 2 * time.Second
	inv11RPCTimeoutMedium  = 3 * time.Second
	inv11RPCTimeoutLong    = 5 * time.Second
	inv11WaitShort         = 2 * time.Second
	inv11WaitMedium        = 3 * time.Second
	inv11WaitLong          = 5 * time.Second
	inv11GraceForceTimeout = 50 * time.Millisecond
)

func TestInvariant_INV11_CeaseAcceptingNewRPCsOnShutdown(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	handler := grpcservice.NewIngestHandler(h.Admission, h.KafkaProducer, h.Repo, testutil.NewIdempotencyAdapter(h.Admission), zap.NewNop())
	srv := testutil.StartGRPCServer(t, handler)

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv11-01",
		AccountID:  "acct-synth-inv11-01",
		MeterID:    "meter-synth-inv11-01",
		QuotaLimit: inv11QuotaFiftyMillion,
	})

	resp, err := srv.Client.IngestUsage(ctx, new(ingestv1.IngestUsageRequest{
		TenantId:       fx.TenantUUID.String(),
		AccountId:      fx.AccountID,
		MeterId:        fx.MeterID,
		IdempotencyKey: "idem-synth-inv11-preshutdown-01",
		DeltaMicro:     inv11SmallDelta,
		EventTime:      timestamppb.Now(),
	}))
	if err != nil || !resp.GetAdmitted() {
		t.Fatalf("[%s] expected request acquisition to succeed before shutdown: %v",
			testutil.ErrCodeInv11UngracefulDrop, err)
	}

	srv.Server.GracefulStop()

	for i := range inv11RejectedAttempts {
		rejectCtx, cancel := context.WithTimeout(ctx, inv11RejectTimeout)
		_, callErr := srv.Client.IngestUsage(rejectCtx, new(ingestv1.IngestUsageRequest{
			TenantId:       fx.TenantUUID.String(),
			AccountId:      fx.AccountID,
			MeterId:        fx.MeterID,
			IdempotencyKey: fmt.Sprintf("idem-synth-inv11-postshutdown-%02d", i),
			DeltaMicro:     inv11SmallDelta,
			EventTime:      timestamppb.Now(),
		}))
		cancel()
		if callErr == nil {
			t.Fatalf("[%s] VIOLATION: new request accepted after SIGTERM was triggered!",
				testutil.ErrCodeInv11UngracefulDrop)
		}
	}

	if waitErr := srv.Wait(inv11WaitMedium); waitErr != nil {
		t.Fatalf("[%s] unexpected server exit error: %v", testutil.ErrCodeInv11UngracefulDrop, waitErr)
	}
}

func TestInvariant_INV11_DrainInFlightBatchesWithinGracePeriod(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv11-02",
		AccountID:  "acct-synth-inv11-02",
		MeterID:    "meter-synth-inv11-02",
		QuotaLimit: inv11QuotaFiftyMillion,
	})

	topic, producer := testutil.NewLiveProducer(t, "inv11-drain")
	handler := grpcservice.NewIngestHandler(h.Admission, producer, h.Repo, testutil.NewIdempotencyAdapter(h.Admission), zap.NewNop())
	inFlightArrived := make(chan struct{}, 1)
	handler.SetOnRequestEnter(func() {
		select {
		case inFlightArrived <- struct{}{}:
		default:
		}
	})
	srv := testutil.StartGRPCServer(t, handler)

	var wg sync.WaitGroup
	var completedCount atomic.Int32
	var admittedCount atomic.Int32

	for i := range inv11InFlightCount {
		wg.Go(func() {
			reqCtx, cancel := context.WithTimeout(ctx, inv11RPCTimeoutLong)
			defer cancel()

			resp, reqErr := srv.Client.IngestUsage(reqCtx, new(ingestv1.IngestUsageRequest{
				TenantId:       fx.TenantUUID.String(),
				AccountId:      fx.AccountID,
				MeterId:        fx.MeterID,
				IdempotencyKey: fmt.Sprintf("idem-synth-inv11-drain-%02d", i),
				DeltaMicro:     inv11DrainDelta,
				EventTime:      timestamppb.Now(),
			}))
			if reqErr == nil && resp.GetAdmitted() {
				admittedCount.Add(1)
			}
			completedCount.Add(1)
		})
	}

	arrivalTimer := time.NewTimer(inv11ArrivalTimeout)
	select {
	case <-inFlightArrived:
		arrivalTimer.Stop()
	case <-arrivalTimer.C:
		t.Fatalf("[%s] timed out waiting for in-flight RPC arrival", testutil.ErrCodeInv11UngracefulDrop)
	}

	srv.Server.GracefulStop()
	wg.Wait()

	if err := srv.Wait(inv11WaitLong); err != nil {
		t.Fatalf("[%s] unexpected server exit error: %v", testutil.ErrCodeInv11UngracefulDrop, err)
	}
	if completed := completedCount.Load(); completed != inv11InFlightCount {
		t.Fatalf("[%s] expected %d requests to complete, got %d",
			testutil.ErrCodeInv11UngracefulDrop, inv11InFlightCount, completed)
	}
	admitted := admittedCount.Load()
	if admitted <= 0 {
		t.Fatalf("[%s] expected admittedCount > 0 during graceful drain, got %d",
			testutil.ErrCodeInv11UngracefulDrop, admitted)
	}

	stopConsumer := testutil.StartLiveConsumer(ctx, t, h.Repo, topic, "", kafka.ConsumerConfig{})
	waitForDrainedConsumedUnits(
		ctx, t, h, fx,
		testutil.ErrCodeInv11UngracefulDrop,
		int(admitted),
		testutil.MicroUnit(admitted)*testutil.MicroUnit(inv11DrainDelta),
	)
	stopConsumer()
}

func TestInvariant_INV11_ZeroMessageLossAcrossShutdownLifecycle(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv11-03",
		AccountID:  "acct-synth-inv11-03",
		MeterID:    "meter-synth-inv11-03",
		QuotaLimit: inv11QuotaHundredMil,
	})

	topic, producer := testutil.NewLiveProducer(t, "inv11-loss")
	handler := grpcservice.NewIngestHandler(h.Admission, producer, h.Repo, testutil.NewIdempotencyAdapter(h.Admission), zap.NewNop())
	srv := testutil.StartGRPCServer(t, handler)

	var acknowledgedKeys []string
	var ackMu sync.Mutex
	var stopOnce sync.Once
	var rejectedCount atomic.Int32
	var wg sync.WaitGroup

	for i := range inv11TotalLossAttempts {
		wg.Go(func() {
			idemKey := fmt.Sprintf("idem-synth-inv11-loss-%02d", i)
			reqCtx, cancel := context.WithTimeout(ctx, inv11RPCTimeoutMedium)
			defer cancel()

			resp, reqErr := srv.Client.IngestUsage(reqCtx, new(ingestv1.IngestUsageRequest{
				TenantId:       fx.TenantUUID.String(),
				AccountId:      fx.AccountID,
				MeterId:        fx.MeterID,
				IdempotencyKey: idemKey,
				DeltaMicro:     inv11LossDelta,
				EventTime:      timestamppb.Now(),
			}))
			if reqErr != nil || resp == nil || !resp.GetAdmitted() {
				rejectedCount.Add(1)
				return
			}

			ackMu.Lock()
			acknowledgedKeys = append(acknowledgedKeys, idemKey)
			ackMu.Unlock()
			if i >= inv11TriggerStopIdx {
				stopOnce.Do(func() { go srv.Server.GracefulStop() })
			}
		})
	}

	wg.Wait()
	stopOnce.Do(func() { srv.Server.GracefulStop() })

	if err := srv.Wait(inv11WaitLong); err != nil {
		t.Fatalf("[%s] server exit error: %v", testutil.ErrCodeInv11UngracefulDrop, err)
	}

	if len(acknowledgedKeys) == 0 {
		t.Fatalf("[%s] expected at least 1 acknowledged request across shutdown lifecycle", testutil.ErrCodeInv11UngracefulDrop)
	}
	totalAccounted := int32(len(acknowledgedKeys)) + rejectedCount.Load()
	if totalAccounted != inv11TotalLossAttempts {
		t.Fatalf("[%s] accounting gap: total accounted %d != %d",
			testutil.ErrCodeInv11UngracefulDrop, totalAccounted, inv11TotalLossAttempts)
	}

	stopConsumer := testutil.StartLiveConsumer(ctx, t, h.Repo, topic, "", kafka.ConsumerConfig{})
	waitForDrainedConsumedUnits(
		ctx, t, h, fx,
		testutil.ErrCodeInv11UngracefulDrop,
		len(acknowledgedKeys),
		testutil.MicroUnit(len(acknowledgedKeys))*testutil.MicroUnit(inv11LossDelta),
	)
	for _, key := range acknowledgedKeys {
		exists, hasErr := h.Store.HasEvent(ctx, fx.TenantID, fx.AccountID, key)
		if hasErr != nil || !exists {
			t.Fatalf("[%s] acknowledged key %q missing from durable ledger (exists=%v, err=%v)",
				testutil.ErrCodeInv11UngracefulDrop, key, exists, hasErr)
		}
	}
	stopConsumer()
}

func TestInvariant_INV11_GracePeriodTimeoutEnforcement(t *testing.T) {
	h := testutil.NewTestHarness(t)
	handler := grpcservice.NewIngestHandler(h.Admission, h.KafkaProducer, h.Repo, testutil.NewIdempotencyAdapter(h.Admission), zap.NewNop())
	srv := testutil.StartGRPCServer(t, handler)

	stopDone := make(chan struct{})
	go func() {
		srv.Server.GracefulStop()
		close(stopDone)
	}()

	graceTimer := time.NewTimer(inv11GraceForceTimeout)
	select {
	case <-stopDone:
		graceTimer.Stop()
	case <-graceTimer.C:
		srv.Server.Stop()
	}

	if err := srv.Wait(inv11WaitShort); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		t.Fatalf("[%s] unexpected exit error: %v", testutil.ErrCodeInv11UngracefulDrop, err)
	}
}
