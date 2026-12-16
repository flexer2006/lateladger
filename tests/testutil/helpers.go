package testutil

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/admission"
	"github.com/flexer2006/lateledger/internal/domain"
	grpcservice "github.com/flexer2006/lateledger/internal/grpc"
	"github.com/flexer2006/lateledger/internal/kafka"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

type MicroUnit = domain.MicroUnit

const (
	ErrCodeInv01DupCharge           = "F-INV01-DUP-CHARGE"
	ErrCodeInv02OverAdmit           = "F-INV02-OVER-ADMIT"
	ErrCodeInv03UndurableAck        = "F-INV03-UNDURABLE-ACK"
	ErrCodeInv04CacheAsAuthority    = "F-INV04-CACHE-AS-AUTHORITY"
	ErrCodeInv05DegradeCascade500   = "F-INV05-DEGRADE-CASCADE-500"
	ErrCodeInv06ConsumerDoubleCount = "F-INV06-CONSUMER-DOUBLE-COUNT"
	ErrCodeInv07OffsetBeforeCommit  = "F-INV07-OFFSET-BEFORE-COMMIT"
	ErrCodeInv08MutateClosedWindow  = "F-INV08-MUTATE-CLOSED-WINDOW"
	ErrCodeInv09LateEventOverwrite  = "F-INV09-LATE-EVENT-OVERWRITE"
	ErrCodeInv10TenantCrossLeak     = "F-INV10-TENANT-CROSS-LEAK"
	ErrCodeInv11UngracefulDrop      = "F-INV11-UNGRACEFUL-DROP"
	ErrCodeInv12TraceGap            = "F-INV12-TRACE-GAP"

	TriggerErrIllegalMutation         = "ILLEGAL_MUTATION"
	TriggerErrIllegalSnapshotMutation = "ILLEGAL_SNAPSHOT_MUTATION"
	TriggerErrIllegalStateTransition  = "ILLEGAL_STATE_TRANSITION"

	SynthTraceParent          = "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01"
	DefaultGracePeriod        = 15 * time.Minute
	DefaultGracePeriodSeconds = int32(900)

	synthTracePrefixHi           = uint64(0x0102030405060708)
	defaultLiveConsumerBatchSize = 100
	defaultLiveConsumerPoll      = 50 * time.Millisecond
	defaultLiveConsumerCommit    = 2 * time.Second
	defaultLiveConsumerDrain     = 3 * time.Second
	snapshotMutationDelta        = int64(1000)

	synthTenantPrefix = "tenant-synth"
	synthAcctPrefix   = "acct-synth"
	synthWindowPrefix = "win-synth"
	synthTopicPrefix  = "topic-synth"
	synthGroupPrefix  = "grp-synth"
)

var (
	SynthEpoch = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

	synthRunID   = fmt.Sprintf("%08x", uint32(time.Now().UnixNano()))
	idCounter    atomic.Uint64
	traceCounter atomic.Uint64
)

func NextSyntheticID(prefix string) string {
	return fmt.Sprintf("%s-%s-%06d", prefix, synthRunID, idCounter.Add(1))
}

func GenerateTraceParent() string {
	idx := traceCounter.Add(1)
	return fmt.Sprintf("00-%016x%016x-%016x-01", synthTracePrefixHi, idx, idx)
}

func ExtractTraceID(tp string) (string, error) {
	_, traceID, _, _, err := telemetry.ParseTraceParent(tp)
	return traceID, err
}

func Eventually(tb testing.TB, timeout, pollInterval time.Duration, condition func() bool) {
	tb.Helper()
	if condition() {
		return
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		<-ticker.C
		if condition() {
			return
		}
	}
	tb.Fatalf("condition not satisfied within %v timeout", timeout)
}

func NewWindowInterval(start, end time.Time) domain.HalfOpenInterval {
	iv, err := domain.NewHalfOpenInterval(start, end)
	if err != nil {
		return domain.HalfOpenInterval{Start: start.UTC(), End: end.UTC()}
	}

	return iv
}

type UsageEvent struct {
	EventTime, CreatedAt                                                         time.Time
	EventID, TenantID, AccountID, MeterID, WindowID, IdempotencyKey, TraceParent string
	Units                                                                        MicroUnit
	KafkaOffset                                                                  int64
	KafkaPartition                                                               int32
}

func CalculateChecksum(events []UsageEvent) string {
	if len(events) == 0 {
		return domain.ComputeSnapshotChecksum(nil)
	}

	items := make([]domain.EventDigestItem, len(events))
	for i, ev := range events {
		items[i] = domain.EventDigestItem{
			EventID:   ev.EventID,
			Amount:    int64(ev.Units),
			EventTime: ev.EventTime,
		}
	}

	return domain.ComputeSnapshotChecksum(items)
}

type IdempotencyAdapter struct {
	Engine *admission.RedisEngine
}

var _ grpcservice.IdempotencyCoordinator = (*IdempotencyAdapter)(nil)

func NewIdempotencyAdapter(engine *admission.RedisEngine) grpcservice.IdempotencyCoordinator {
	if engine == nil {
		return nil
	}
	return new(IdempotencyAdapter{Engine: engine})
}

func (a *IdempotencyAdapter) ClaimIdempotency(
	ctx context.Context,
	tenantID uuid.UUID,
	accountID, meterID, idempotencyKey, fingerprint string,
	ttl time.Duration,
) (*grpcservice.IdempotencyClaim, error) {
	res, err := a.Engine.ClaimIdempotency(ctx, tenantID, accountID, meterID, idempotencyKey, fingerprint, ttl)
	if err != nil || res == nil {
		return nil, err
	}
	return new(grpcservice.IdempotencyClaim{
		Status:   grpcservice.IdempotencyStatus(res.Status),
		Degraded: res.Degraded,
		Record: grpcservice.IdempotencyRecord{
			State:        res.Record.State,
			Fingerprint:  res.Record.Fingerprint,
			Nonce:        res.Record.Nonce,
			EventID:      res.Record.EventID,
			Remaining:    res.Record.Remaining,
			Epoch:        res.Record.Epoch,
			Degraded:     res.Record.Degraded,
			WALPersisted: res.Record.WALPersisted,
		},
	}), nil
}

func (a *IdempotencyAdapter) FinalizeIdempotency(
	ctx context.Context,
	tenantID uuid.UUID,
	idempotencyKey, nonce string,
	rec grpcservice.IdempotencyRecord,
	ttl time.Duration,
) error {
	return a.Engine.FinalizeIdempotency(ctx, tenantID, idempotencyKey, nonce, admission.IdempotencyRecord{
		State:        rec.State,
		Fingerprint:  rec.Fingerprint,
		Nonce:        rec.Nonce,
		EventID:      rec.EventID,
		Remaining:    rec.Remaining,
		Epoch:        rec.Epoch,
		Degraded:     rec.Degraded,
		WALPersisted: rec.WALPersisted,
	}, ttl)
}

func (a *IdempotencyAdapter) ReleaseIdempotency(
	ctx context.Context,
	tenantID uuid.UUID,
	idempotencyKey, nonce string,
) error {
	return a.Engine.ReleaseIdempotency(ctx, tenantID, idempotencyKey, nonce)
}

func (a *IdempotencyAdapter) LookupDurableReplay(
	ctx context.Context,
	tenantID uuid.UUID,
	accountID, meterID, idempotencyKey, fingerprint string,
) (*domain.AdmissionResult, error) {
	return a.Engine.LookupDurableReplay(ctx, tenantID, accountID, meterID, idempotencyKey, fingerprint)
}

type SeedOpts struct {
	TenantID, AccountID, MeterID string
	QuotaLimit                   MicroUnit
	AllowOverage                 bool
}

type SeedFixture struct {
	TenantID, AccountID, MeterID string
	QuotaLimit                   MicroUnit
	TenantUUID                   uuid.UUID
}

func SeedAccount(tb testing.TB, h *TestHarness, opts SeedOpts) SeedFixture {
	tb.Helper()

	tenantID := cmp.Or(opts.TenantID, NextSyntheticID(synthTenantPrefix))
	accountID := cmp.Or(opts.AccountID, NextSyntheticID(synthAcctPrefix))
	meterID := cmp.Or(opts.MeterID, DefaultMeterID)
	tenantUUID := ParseOrDeriveTenantUUID(tenantID)

	if err := h.Store.SeedAccount(tb.Context(), tenantID, accountID, meterID, opts.QuotaLimit, opts.AllowOverage); err != nil {
		tb.Fatalf("SeedAccount failed: %v", err)
	}

	return SeedFixture{
		TenantID:   tenantID,
		AccountID:  accountID,
		MeterID:    meterID,
		QuotaLimit: opts.QuotaLimit,
		TenantUUID: tenantUUID,
	}
}

func SeedAccountAndRehydrate(tb testing.TB, h *TestHarness, opts SeedOpts) SeedFixture {
	tb.Helper()

	fx := SeedAccount(tb, h, opts)
	if err := h.Admission.RehydrateQuota(tb.Context(), fx.TenantUUID, fx.AccountID, fx.MeterID); err != nil {
		tb.Fatalf("RehydrateQuota failed: %v", err)
	}

	return fx
}

type WindowOpts struct {
	StartTime, EndTime, WatermarkTime time.Time
	WindowID, MeterID                 string
	Status                            domain.WindowState
	GracePeriodSeconds                int32
	TenantUUID                        uuid.UUID
}

func CreateBillingWindow(ctx context.Context, tb testing.TB, repo *postgres.Repo, opts WindowOpts) string {
	tb.Helper()

	windowID := cmp.Or(opts.WindowID, NextSyntheticID(synthWindowPrefix))
	meterID := cmp.Or(opts.MeterID, DefaultMeterID)
	status := cmp.Or(opts.Status, domain.WindowStateOpen)
	graceSec := cmp.Or(opts.GracePeriodSeconds, DefaultGracePeriodSeconds)
	watermark := opts.WatermarkTime
	if watermark.IsZero() {
		watermark = opts.EndTime.Add(time.Duration(graceSec) * time.Second)
	}

	if err := repo.CreateBillingWindow(ctx, new(domain.BillingWindow{
		TenantID:           opts.TenantUUID,
		WindowID:           windowID,
		MeterID:            meterID,
		StartTime:          opts.StartTime,
		EndTime:            opts.EndTime,
		WatermarkTime:      watermark,
		GracePeriodSeconds: graceSec,
		Status:             status,
	})); err != nil {
		tb.Fatalf("CreateBillingWindow(%s) failed: %v", windowID, err)
	}

	return windowID
}

type GRPCServerHandle struct {
	Client ingestv1.IngestServiceClient
	serveE error
	Conn   *grpc.ClientConn
	Server *grpcservice.Server
	done   chan struct{}
	errMu  sync.Mutex
}

func (g *GRPCServerHandle) Wait(timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-g.done:
		g.errMu.Lock()
		defer g.errMu.Unlock()
		return g.serveE
	case <-timer.C:
		return fmt.Errorf("gRPC server did not stop within %v", timeout)
	}
}

func StartGRPCServer(tb testing.TB, handler ingestv1.IngestServiceServer) *GRPCServerHandle {
	tb.Helper()

	cfg := grpcservice.DefaultServerConfig()
	cfg.TLS.InsecureDevPlaintext = true
	return StartGRPCServerWithConfig(tb, handler, cfg)
}

func StartGRPCServerWithConfig(tb testing.TB, handler ingestv1.IngestServiceServer, cfg grpcservice.ServerConfig) *GRPCServerHandle {
	tb.Helper()

	srv, err := grpcservice.NewServerWithConfig(tb.Context(), loopbackEphemeralAddr, handler, zap.NewNop(), cfg)
	if err != nil {
		tb.Fatalf("NewServerWithConfig failed: %v", err)
	}

	handle := new(GRPCServerHandle{
		Server: srv,
		done:   make(chan struct{}),
	})
	go func() {
		serveErr := srv.Serve()
		handle.errMu.Lock()
		handle.serveE = serveErr
		handle.errMu.Unlock()
		close(handle.done)
	}()

	tb.Cleanup(func() {
		srv.GracefulStop()
		<-handle.done
	})

	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		tb.Fatalf("grpc.NewClient failed: %v", err)
	}
	tb.Cleanup(func() { _ = conn.Close() })

	handle.Conn = conn
	handle.Client = ingestv1.NewIngestServiceClient(conn)
	return handle
}

func NewLiveProducer(tb testing.TB, prefix string) (string, *kafka.FranzProducer) {
	tb.Helper()

	topic := NextSyntheticID(cmp.Or(prefix, synthTopicPrefix))
	producerClient, err := NewLiveKafkaClient(
		kgo.DefaultProduceTopic(topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		tb.Fatalf("NewLiveKafkaClient(producer) failed: %v", err)
	}

	producer := kafka.NewFranzProducerWithClient(producerClient, topic, kafka.NewJSONCodec())
	tb.Cleanup(func() { _ = producer.Close() })

	return topic, producer
}

func StartLiveConsumer(
	ctx context.Context,
	tb testing.TB,
	repo *postgres.Repo,
	topic, group string,
	cfg kafka.ConsumerConfig,
) func() {
	tb.Helper()

	group = cmp.Or(group, NextSyntheticID(synthGroupPrefix))
	cfg.Topic = topic
	cfg.ConsumerGroup = group
	cfg.BatchSize = cmp.Or(cfg.BatchSize, defaultLiveConsumerBatchSize)
	cfg.PollTimeout = cmp.Or(cfg.PollTimeout, defaultLiveConsumerPoll)
	cfg.CommitTimeout = cmp.Or(cfg.CommitTimeout, defaultLiveConsumerCommit)
	cfg.DrainGracePeriod = cmp.Or(cfg.DrainGracePeriod, defaultLiveConsumerDrain)

	consumerClient, err := newLiveKafkaClientCtx(
		ctx,
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		tb.Fatalf("NewLiveKafkaClient(consumer) failed: %v", err)
	}

	processor := kafka.NewBatchProcessor(repo, kafka.NewJSONCodec(), group, topic)
	consumer := kafka.NewConsumerWithClient(consumerClient, cfg, repo, processor, zap.NewNop())

	consumerCtx, cancelConsumer := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = consumer.Start(consumerCtx)
	}()

	var stopOnce sync.Once
	stop := func() {
		stopOnce.Do(func() {
			cancelConsumer()
			_ = consumer.Stop()
			<-done
		})
	}
	tb.Cleanup(stop)

	return stop
}

func PollKafkaRecords(ctx context.Context, tb testing.TB, topic string, wantCount int) []*kgo.Record {
	tb.Helper()

	cl, err := newLiveKafkaClientCtx(
		ctx,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			topic: {0: kgo.NewOffset().AtStart()},
		}),
	)
	if err != nil {
		tb.Fatalf("NewLiveKafkaClient(poll) failed: %v", err)
	}
	defer cl.Close()

	records := make([]*kgo.Record, 0, wantCount)
	deadline := time.Now().Add(defaultOpTimeout)
	for len(records) < wantCount && time.Now().Before(deadline) {
		pollCtx, cancel := context.WithTimeout(ctx, defaultLiveConsumerCommit)
		fetches := cl.PollRecords(pollCtx, wantCount-len(records))
		cancel()
		if fetches.IsClientClosed() {
			break
		}
		iter := fetches.RecordIter()
		for !iter.Done() {
			records = append(records, iter.Next())
		}
	}
	return records
}

func AssertImmutabilityTriggers(
	ctx context.Context,
	tb testing.TB,
	repo *postgres.Repo,
	tenantUUID uuid.UUID,
	windowID string,
	snapTotal int64,
	includeLateAdjustments bool,
) {
	tb.Helper()

	type mutationCase struct {
		name, query, wantErr string
		args                 []any
	}

	baseCases := [...]mutationCase{
		{
			name:    "usage_events_update_rejected",
			query:   MutateUsageEventsUpdateByWindowSQL,
			wantErr: TriggerErrIllegalMutation,
			args:    []any{tenantUUID, windowID},
		},
		{
			name:    "usage_events_delete_rejected",
			query:   MutateUsageEventsDeleteByWindowSQL,
			wantErr: TriggerErrIllegalMutation,
			args:    []any{tenantUUID, windowID},
		},
		{
			name:    "window_snapshots_update_rejected",
			query:   MutateWindowSnapshotsUpdateSQL,
			wantErr: TriggerErrIllegalSnapshotMutation,
			args:    []any{snapTotal + snapshotMutationDelta, tenantUUID, windowID},
		},
		{
			name:    "window_snapshots_delete_rejected",
			query:   MutateWindowSnapshotsDeleteSQL,
			wantErr: TriggerErrIllegalSnapshotMutation,
			args:    []any{tenantUUID, windowID},
		},
		{
			name:    "billing_windows_reopen_rejected",
			query:   MutateBillingWindowsReopenSQL,
			wantErr: TriggerErrIllegalStateTransition,
			args:    []any{string(domain.WindowStateOpen), tenantUUID, windowID},
		},
	}

	cases := baseCases[:]
	if includeLateAdjustments {
		lateCases := [...]mutationCase{
			{
				name:    "late_adjustments_update_rejected",
				query:   MutateLateAdjustmentsUpdateByWindowSQL,
				wantErr: TriggerErrIllegalMutation,
				args:    []any{tenantUUID, windowID},
			},
			{
				name:    "late_adjustments_delete_rejected",
				query:   MutateLateAdjustmentsDeleteByWindowSQL,
				wantErr: TriggerErrIllegalMutation,
				args:    []any{tenantUUID, windowID},
			},
		}
		cases = slices.Concat(baseCases[:], lateCases[:])
	}

	if t, ok := tb.(*testing.T); ok {
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if err := AssertClosedWindowMutationRejected(ctx, repo, tenantUUID, tc.query, tc.wantErr, tc.args...); err != nil {
					t.Fatalf("%s: %v", tc.name, err)
				}
			})
		}
		return
	}

	for _, tc := range cases {
		if err := AssertClosedWindowMutationRejected(ctx, repo, tenantUUID, tc.query, tc.wantErr, tc.args...); err != nil {
			tb.Fatalf("%s: %v", tc.name, err)
		}
	}
}

func RunConcurrent(n int, fn func(i int)) {
	startBarrier := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			<-startBarrier
			fn(i)
		})
	}
	close(startBarrier)
	wg.Wait()
}

func WithAppRole(ctx context.Context, tb testing.TB, pool *pgxpool.Pool, fn func(conn *pgxpool.Conn)) {
	tb.Helper()

	conn, err := pool.Acquire(ctx)
	if err != nil {
		tb.Fatalf("acquire pg connection for app role: %v", err)
	}
	defer conn.Release()

	if _, grantErr := conn.Exec(ctx, EnsureAppRoleGrantsSQL); grantErr != nil {
		tb.Fatalf("ensure app role grants: %v", grantErr)
	}
	if _, roleErr := conn.Exec(ctx, SetAppRoleSQL); roleErr != nil {
		tb.Fatalf("switch role to app role: %v", roleErr)
	}
	defer func() {
		_, _ = conn.Exec(context.WithoutCancel(ctx), ResetRoleSQL)
	}()

	fn(conn)
}
