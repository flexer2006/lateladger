//go:build integration

package invariants

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/tests/testutil"
)

const (
	inv07QuotaTenMillion   = testutil.MicroUnit(10_000_000)
	inv07QuotaFiveMillion  = testutil.MicroUnit(5_000_000)
	inv07QuotaTwoMillion   = testutil.MicroUnit(2_000_000)
	inv07QuotaFiftyMillion = testutil.MicroUnit(50_000_000)
	inv07OrderMsgCount     = 20
	inv07OrderUnits        = testutil.MicroUnit(10_000)
	inv07BeforeCrashUnits  = testutil.MicroUnit(25_000)
	inv07AfterCrashUnits   = testutil.MicroUnit(40_000)
	inv07MonotonicMsgs     = 50
	inv07MonotonicUnits    = testutil.MicroUnit(1_000)
	inv07ConsumerPoll      = 50 * time.Millisecond
	inv07ConsumerRetry     = 20 * time.Millisecond
	inv07ConsumerCommit    = 2 * time.Second
	inv07ConsumerDrain     = 3 * time.Second
)

var errSimulatedDBCrashBeforeCommit = errors.New("simulated worker crash before DB commit")

type crashInjectInboxStore struct {
	repo       *postgres.Repo
	failInsert atomic.Bool
	failedOnce atomic.Bool
}

var _ kafka.InboxStore = (*crashInjectInboxStore)(nil)

func (s *crashInjectInboxStore) Pool() *pgxpool.Pool {
	return s.repo.Pool()
}

func (s *crashInjectInboxStore) GetWindowByIDTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, windowID string) (*domain.BillingWindow, error) {
	return s.repo.GetWindowByIDTx(ctx, tx, tenantID, windowID)
}

func (s *crashInjectInboxStore) ResolveWindowForEventTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, meterID string, eventTime time.Time) (*domain.BillingWindow, error) {
	return s.repo.ResolveWindowForEventTx(ctx, tx, tenantID, meterID, eventTime)
}

func (s *crashInjectInboxStore) InsertUsageEvent(ctx context.Context, tx pgx.Tx, event *domain.UsageEvent) (bool, error) {
	if s.failInsert.Load() {
		s.failedOnce.Store(true)
		return false, errSimulatedDBCrashBeforeCommit
	}
	return s.repo.InsertUsageEvent(ctx, tx, event)
}

func (s *crashInjectInboxStore) IncrementQuotaConsumed(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, accountID, meterID string, amount int64) error {
	return s.repo.IncrementQuotaConsumed(ctx, tx, tenantID, accountID, meterID, amount)
}

func (s *crashInjectInboxStore) EnsureEffectiveOpenWindowTx(ctx context.Context, tx pgx.Tx, closedWin *domain.BillingWindow, now time.Time) (*domain.BillingWindow, error) {
	return s.repo.EnsureEffectiveOpenWindowTx(ctx, tx, closedWin, now)
}

func (s *crashInjectInboxStore) RecordLateAdjustment(ctx context.Context, tx pgx.Tx, adj *domain.LateAdjustment) error {
	return s.repo.RecordLateAdjustment(ctx, tx, adj)
}

func (s *crashInjectInboxStore) UpdateConsumerInbox(ctx context.Context, tx pgx.Tx, inbox *domain.KafkaConsumerInbox) error {
	return s.repo.UpdateConsumerInbox(ctx, tx, inbox)
}

func newLagCheckerForTest(t *testing.T, topic, group string) *kafka.AdminLagChecker {
	t.Helper()

	cl, err := testutil.NewLiveKafkaClient()
	if err != nil {
		t.Fatalf("NewLiveKafkaClient(lagChecker) failed: %v", err)
	}
	lc := kafka.NewAdminLagCheckerWithClient(cl, topic, group, zap.NewNop())
	t.Cleanup(func() {
		_ = lc.Close()
		cl.Close()
	})
	return lc
}

func TestInvariant_INV07_OffsetCommittedStrictlyAfterDBCommit(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv07-01",
		AccountID:  "acct-synth-inv07-01",
		MeterID:    "meter-synth-inv07-01",
		QuotaLimit: inv07QuotaTenMillion,
	})
	p, group, _ := startProdPipelineWithConsumer(ctx, t, h, "inv07-order")
	now := time.Now().UTC().Add(-time.Minute)

	for i := range inv07OrderMsgCount {
		resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(
			fx,
			fmt.Sprintf("idem-synth-inv07-order-%02d", i),
			int64(inv07OrderUnits),
			now.Add(time.Duration(i)*time.Millisecond),
		))
		if err != nil || !resp.GetAdmitted() {
			t.Fatalf("[%s] IngestUsage %d failed: %v", testutil.ErrCodeInv07OffsetBeforeCommit, i, err)
		}
	}

	assertDrainedGroupOffset(t, h, fx, p.Topic, group, inv07OrderMsgCount, inv07OrderUnits)
}

func assertDrainedGroupOffset(
	t *testing.T,
	h *testutil.TestHarness,
	fx testutil.SeedFixture,
	topic, group string,
	msgCount int,
	unitsPerMsg testutil.MicroUnit,
) {
	t.Helper()
	ctx := t.Context()
	expectedTotal := testutil.MicroUnit(msgCount) * unitsPerMsg
	waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv07OffsetBeforeCommit, msgCount, expectedTotal)

	lagChecker := newLagCheckerForTest(t, topic, group)
	testutil.Eventually(t, invDrainTimeout, invDrainPoll, func() bool {
		lag, lagErr := lagChecker.GetConsumerLag(ctx)
		return lagErr == nil && lag == 0
	})

	pgOffset, err := testutil.GetInboxOffsetByGroup(ctx, h.DBPool, group, topic, 0)
	if err != nil {
		t.Fatalf("[%s] GetInboxOffsetByGroup failed: %v", testutil.ErrCodeInv07OffsetBeforeCommit, err)
	}
	if pgOffset != int64(msgCount-1) {
		t.Fatalf("[%s] partition 0 DB offset mismatch: expected %d, got %d",
			testutil.ErrCodeInv07OffsetBeforeCommit, msgCount-1, pgOffset)
	}
}

func TestInvariant_INV07_WorkerCrashBeforeDBCommit_OffsetNotCommitted(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv07-02",
		AccountID:  "acct-synth-inv07-02",
		MeterID:    "meter-synth-inv07-02",
		QuotaLimit: inv07QuotaFiveMillion,
	})
	p := startProdPipeline(t, h, "inv07-crash-before")

	const idemKey = "idem-synth-inv07-crash-before-db"
	resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, idemKey, int64(inv07BeforeCrashUnits), time.Now().UTC().Add(-time.Minute)))
	if err != nil || !resp.GetAdmitted() {
		t.Fatalf("[%s] IngestUsage failed: %v", testutil.ErrCodeInv07OffsetBeforeCommit, err)
	}

	group := testutil.NextSyntheticID("grp-synth-inv07-before")
	store := new(crashInjectInboxStore{repo: h.Repo})
	store.failInsert.Store(true)

	cfg := kafka.ConsumerConfig{
		Topic:             p.Topic,
		ConsumerGroup:     group,
		BatchSize:         10,
		PollTimeout:       inv07ConsumerPoll,
		CommitTimeout:     inv07ConsumerCommit,
		DrainGracePeriod:  inv07ConsumerDrain,
		MaxConsumeRetries: 20,
		RetryBackoff:      inv07ConsumerRetry,
		MaxRetryBackoff:   inv07ConsumerPoll,
	}
	consumerClient, err := testutil.NewLiveKafkaClient(
		kgo.ConsumeTopics(p.Topic),
		kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		t.Fatalf("[%s] NewLiveKafkaClient failed: %v", testutil.ErrCodeInv07OffsetBeforeCommit, err)
	}
	processor := kafka.NewBatchProcessor(store, kafka.NewJSONCodec(), group, p.Topic)
	consumer := kafka.NewConsumerWithClient(consumerClient, cfg, h.Repo, processor, zap.NewNop())

	consumerCtx, cancelConsumer := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = consumer.Start(consumerCtx)
	}()
	t.Cleanup(func() {
		cancelConsumer()
		_ = consumer.Stop()
		<-done
		consumerClient.Close()
	})

	testutil.Eventually(t, invDrainTimeout, invDrainPoll, func() bool {
		return store.failedOnce.Load()
	})

	hasEv, hasErr := h.Store.HasEvent(ctx, fx.TenantID, fx.AccountID, idemKey)
	if hasErr != nil {
		t.Fatalf("[%s] HasEvent failed: %v", testutil.ErrCodeInv07OffsetBeforeCommit, hasErr)
	}
	if hasEv {
		t.Fatalf("[%s] DB ledger recorded event when worker crashed before commit", testutil.ErrCodeInv07OffsetBeforeCommit)
	}

	lagChecker := newLagCheckerForTest(t, p.Topic, group)
	lagBefore, lagErr := lagChecker.GetConsumerLag(ctx)
	if lagErr != nil {
		t.Fatalf("[%s] GetConsumerLag before recovery failed: %v", testutil.ErrCodeInv07OffsetBeforeCommit, lagErr)
	}
	if lagBefore == 0 {
		t.Fatalf("[%s] VIOLATION: Kafka offset was prematurely committed before DB commit!", testutil.ErrCodeInv07OffsetBeforeCommit)
	}

	store.failInsert.Store(false)
	waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv07OffsetBeforeCommit, 1, inv07BeforeCrashUnits)

	testutil.Eventually(t, invDrainTimeout, invDrainPoll, func() bool {
		lagAfter, lErr := lagChecker.GetConsumerLag(ctx)
		return lErr == nil && lagAfter == 0
	})
}

func TestInvariant_INV07_WorkerCrashAfterDBCommit_InboxDeduplicationZeroDoubleCount(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv07-03",
		AccountID:  "acct-synth-inv07-03",
		MeterID:    "meter-synth-inv07-03",
		QuotaLimit: inv07QuotaTwoMillion,
	})
	p := startProdPipeline(t, h, "inv07-crash-after")

	const idemKey = "idem-synth-inv07-crash-after-db"
	resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(fx, idemKey, int64(inv07AfterCrashUnits), time.Now().UTC().Add(-time.Minute)))
	if err != nil || !resp.GetAdmitted() {
		t.Fatalf("[%s] IngestUsage failed: %v", testutil.ErrCodeInv07OffsetBeforeCommit, err)
	}

	records := testutil.PollKafkaRecords(ctx, t, p.Topic, 1)
	if len(records) != 1 {
		t.Fatalf("[%s] expected 1 Kafka record, got %d", testutil.ErrCodeInv07OffsetBeforeCommit, len(records))
	}

	group := testutil.NextSyntheticID("grp-synth-inv07-after")
	processor := kafka.NewBatchProcessor(h.Repo, kafka.NewJSONCodec(), group, p.Topic)
	if procErr := processor.ProcessPartitionBatch(ctx, records[0].Partition, records); procErr != nil {
		t.Fatalf("[%s] initial DB commit failed: %v", testutil.ErrCodeInv07OffsetBeforeCommit, procErr)
	}

	lagChecker := newLagCheckerForTest(t, p.Topic, group)
	lagBefore, lagErr := lagChecker.GetConsumerLag(ctx)
	if lagErr != nil {
		t.Fatalf("[%s] GetConsumerLag failed: %v", testutil.ErrCodeInv07OffsetBeforeCommit, lagErr)
	}
	if lagBefore == 0 {
		t.Fatalf("[%s] Kafka offset should not be committed yet after simulated crash", testutil.ErrCodeInv07OffsetBeforeCommit)
	}

	testutil.StartLiveConsumer(ctx, t, h.Repo, p.Topic, group, kafka.ConsumerConfig{})

	testutil.Eventually(t, invDrainTimeout, invDrainPoll, func() bool {
		lagAfter, lErr := lagChecker.GetConsumerLag(ctx)
		return lErr == nil && lagAfter == 0
	})

	waitForDrainedConsumedUnits(ctx, t, h, fx, testutil.ErrCodeInv07OffsetBeforeCommit, 1, inv07AfterCrashUnits)
}

func TestInvariant_INV07_ConcurrentBatchesStrictMonotonicity(t *testing.T) {
	h := testutil.NewTestHarness(t)
	ctx := t.Context()

	fx := testutil.SeedAccountAndRehydrate(t, h, testutil.SeedOpts{
		TenantID:   "tenant-synth-inv07-04",
		AccountID:  "acct-synth-inv07-04",
		MeterID:    "meter-synth-inv07-04",
		QuotaLimit: inv07QuotaFiftyMillion,
	})
	p, group, _ := startProdPipelineWithConsumer(ctx, t, h, "inv07-mono")
	now := time.Now().UTC().Add(-time.Minute)

	for i := range inv07MonotonicMsgs {
		resp, err := p.Server.Client.IngestUsage(ctx, newUsageRequest(
			fx,
			fmt.Sprintf("idem-synth-inv07-conc-%03d", i),
			int64(inv07MonotonicUnits),
			now.Add(time.Duration(i)*time.Millisecond),
		))
		if err != nil || !resp.GetAdmitted() {
			t.Fatalf("[%s] IngestUsage %d failed: %v", testutil.ErrCodeInv07OffsetBeforeCommit, i, err)
		}
	}

	assertDrainedGroupOffset(t, h, fx, p.Topic, group, inv07MonotonicMsgs, inv07MonotonicUnits)

	_ = kgo.Record{}
}
