package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"

	"github.com/flexer2006/lateledger/internal/domain"
)

const (
	defaultReplayClientID     = "lateledger-replay"
	defaultReplayMax40001Runs = 5
)

var (
	errNilReplayStore       = errors.New("replay store must not be nil")
	errInvalidReplayRange   = errors.New("replay offset range is invalid (to_offset < from_offset)")
	errInvalidReplayTimeWnd = errors.New("replay time range is invalid (to_time < from_time)")
)

type ReplayStore interface {
	PoolProvider
	GetWindowByIDTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, windowID string) (*domain.BillingWindow, error)
	ResolveWindowForEventTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, meterID string, eventTime time.Time) (*domain.BillingWindow, error)
	InsertUsageEvent(ctx context.Context, tx pgx.Tx, event *domain.UsageEvent) (bool, error)
	IncrementQuotaConsumed(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, accountID, meterID string, amount int64) error
	EnsureEffectiveOpenWindowTx(ctx context.Context, tx pgx.Tx, closedWin *domain.BillingWindow, now time.Time) (*domain.BillingWindow, error)
	RecordLateAdjustment(ctx context.Context, tx pgx.Tx, adj *domain.LateAdjustment) error
}

type ReplayOptions struct {
	FromTime, ToTime               time.Time
	Topic                          string
	Brokers                        []string
	FromOffset, ToOffset           int64
	Partition                      int32
	DryRun, HasPartition, HasToOff bool
}

type ReplayResult struct {
	RecordsScanned    int64
	RecordsApplied    int64
	DuplicatesSkipped int64
	LateAdjusted      int64
	CorruptSkipped    int64
}

type replayAdapterStore struct {
	ReplayStore
}

func (replayAdapterStore) UpdateConsumerInbox(context.Context, pgx.Tx, *domain.KafkaConsumerInbox) error {
	return nil
}

type replayPollClient interface {
	PollRecords(ctx context.Context, maxPollRecords int) kgo.Fetches
	Close()
}

type replayClientFactory func(brokers []string, topic string, startOffsets map[int32]int64, clientID string) (replayPollClient, error)

type ReplayRunner struct {
	store       InboxStore
	codec       EventCodec
	adminClient lagAdminClient
	logger      *zap.Logger
	newPoller   replayClientFactory
	beginTxFunc func(ctx context.Context) (pgx.Tx, error)
	cfg         ConsumerConfig
}

func NewReplayRunner(cfg ConsumerConfig, store ReplayStore, codec EventCodec, logger *zap.Logger) (*ReplayRunner, error) {
	if store == nil {
		return nil, errNilReplayStore
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid replay consumer config: %w", err)
	}
	if codec == nil {
		codec = NewJSONCodec()
	}
	if logger == nil {
		logger = zap.NewNop()
	}
	return new(ReplayRunner{
		cfg:    cfg,
		store:  replayAdapterStore{ReplayStore: store},
		codec:  codec,
		logger: logger,
		newPoller: func(brokers []string, topic string, startOffsets map[int32]int64, clientID string) (replayPollClient, error) {
			partOffsets := make(map[int32]kgo.Offset, len(startOffsets))
			for part, off := range startOffsets {
				partOffsets[part] = kgo.NewOffset().At(off)
			}
			opts := []kgo.Opt{
				kgo.SeedBrokers(brokers...),
				kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: partOffsets}),
			}
			if clientID != "" {
				opts = append(opts, kgo.ClientID(clientID))
			}
			return kgo.NewClient(opts...)
		},
	}), nil
}

func (r *ReplayRunner) Run(ctx context.Context, opts ReplayOptions) (ReplayResult, error) {
	if r == nil || r.store == nil {
		return ReplayResult{}, errNilReplayStore
	}
	if (opts.HasToOff || opts.ToOffset > 0) && opts.FromOffset > opts.ToOffset {
		return ReplayResult{}, errInvalidReplayRange
	}
	if opts.ToOffset < 0 {
		return ReplayResult{}, errInvalidReplayRange
	}
	if !opts.FromTime.IsZero() && !opts.ToTime.IsZero() && opts.ToTime.Before(opts.FromTime) {
		return ReplayResult{}, errInvalidReplayTimeWnd
	}

	brokers := opts.Brokers
	if len(brokers) == 0 {
		brokers = r.cfg.Brokers
	}
	if len(brokers) == 0 {
		return ReplayResult{}, errProducerEmptyBrokers
	}
	topic := opts.Topic
	if topic == "" {
		topic = r.cfg.Topic
	}
	if topic == "" {
		return ReplayResult{}, errConsumerEmptyTopic
	}

	adminClient, cleanupAdmin, err := r.resolveAdminClient(brokers)
	if err != nil {
		return ReplayResult{}, err
	}
	defer cleanupAdmin()

	startOffsets, endOffsets, err := r.resolveOffsetBounds(ctx, adminClient, topic, opts)
	if err != nil {
		return ReplayResult{}, err
	}
	if len(startOffsets) == 0 {
		return ReplayResult{}, nil
	}

	clientID := r.cfg.ClientID
	if clientID == "" {
		clientID = defaultReplayClientID
	}
	poller, err := r.newPoller(brokers, topic, startOffsets, clientID)
	if err != nil {
		return ReplayResult{}, fmt.Errorf("failed to initialize replay kafka consumer: %w", err)
	}
	defer poller.Close()

	return r.executeReplayLoop(ctx, poller, topic, endOffsets, opts)
}

func (r *ReplayRunner) resolveAdminClient(brokers []string) (lagAdminClient, func(), error) {
	if r.adminClient != nil {
		return r.adminClient, func() {}, nil
	}
	opts := []kgo.Opt{kgo.SeedBrokers(brokers...)}
	if r.cfg.ClientID != "" {
		opts = append(opts, kgo.ClientID(r.cfg.ClientID+"-admin"))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, func() {}, fmt.Errorf("failed to initialize replay admin client: %w", err)
	}
	return cl, cl.Close, nil
}

func (r *ReplayRunner) resolveOffsetBounds(
	ctx context.Context,
	admin lagAdminClient,
	topic string,
	opts ReplayOptions,
) (map[int32]int64, map[int32]int64, error) {
	var partitions []int32
	if opts.HasPartition {
		partitions = []int32{opts.Partition}
	} else {
		var err error
		partitions, err = fetchTopicPartitionsWithClient(ctx, admin, topic)
		if err != nil {
			return nil, nil, err
		}
	}
	if len(partitions) == 0 {
		return nil, nil, nil
	}

	highWatermarks, err := fetchTopicOffsetsByTimestamp(ctx, admin, topic, partitions, latestOffsetTS)
	if err != nil {
		return nil, nil, err
	}

	var timeStarts map[int32]int64
	if !opts.FromTime.IsZero() {
		timeStarts, err = fetchTopicOffsetsByTimestamp(ctx, admin, topic, partitions, opts.FromTime.UTC().UnixMilli())
		if err != nil {
			return nil, nil, err
		}
	}

	var timeEnds map[int32]int64
	if !opts.ToTime.IsZero() {
		timeEnds, err = fetchTopicOffsetsByTimestamp(ctx, admin, topic, partitions, opts.ToTime.UTC().UnixMilli())
		if err != nil {
			return nil, nil, err
		}
	}

	startOffsets := make(map[int32]int64, len(partitions))
	endOffsets := make(map[int32]int64, len(partitions))
	for _, part := range partitions {
		hwm := highWatermarks[part]
		if hwm <= 0 {
			continue
		}

		startOff := max(opts.FromOffset, 0)
		if timeStarts != nil {
			if tsOff, ok := timeStarts[part]; ok && tsOff >= 0 {
				startOff = tsOff
			} else {
				continue
			}
		}

		endInclusive := hwm - 1
		if (opts.HasToOff || opts.ToOffset > 0) && opts.ToOffset < endInclusive {
			endInclusive = opts.ToOffset
		}
		if timeEnds != nil {
			if teOff, ok := timeEnds[part]; ok && teOff >= 0 && teOff <= endInclusive {
				endInclusive = teOff
			}
		}

		if startOff > endInclusive {
			continue
		}
		startOffsets[part] = startOff
		endOffsets[part] = endInclusive
	}

	return startOffsets, endOffsets, nil
}

func (r *ReplayRunner) executeReplayLoop(
	ctx context.Context,
	poller replayPollClient,
	topic string,
	endOffsets map[int32]int64,
	opts ReplayOptions,
) (ReplayResult, error) {
	var result ReplayResult
	remaining := maps.Clone(endOffsets)

	batchSize := r.cfg.BatchSize
	if batchSize <= 0 {
		batchSize = DefaultConsumerBatchSize
	}
	pollTimeout := r.cfg.PollTimeout
	if pollTimeout <= 0 {
		pollTimeout = DefaultPollTimeout
	}

	for len(remaining) > 0 {
		if ctx.Err() != nil {
			return result, ctx.Err()
		}

		pollCtx, cancel := context.WithTimeout(ctx, pollTimeout)
		fetches := poller.PollRecords(pollCtx, batchSize)
		cancel()

		if fetches.IsClientClosed() {
			break
		}

		var pollErr error
		fetches.EachError(func(errTopic string, part int32, err error) {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				return
			}
			pollErr = fmt.Errorf("replay poll error on %s[%d]: %w", errTopic, part, err)
		})
		if pollErr != nil {
			return result, pollErr
		}

		var partErr error
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if partErr != nil || p.Topic != topic {
				return
			}
			targetEnd, ok := remaining[p.Partition]
			if !ok {
				return
			}
			if len(p.Records) == 0 {
				return
			}

			var bounded []*kgo.Record
			for _, rec := range p.Records {
				if rec.Offset > targetEnd {
					continue
				}
				if !opts.FromTime.IsZero() && rec.Timestamp.Before(opts.FromTime) {
					continue
				}
				if !opts.ToTime.IsZero() && rec.Timestamp.After(opts.ToTime) {
					continue
				}
				bounded = append(bounded, rec)
			}

			lastSeen := p.Records[len(p.Records)-1].Offset
			if len(bounded) > 0 {
				if applyErr := r.applyBatchWithRetry(ctx, bounded, opts.DryRun, &result); applyErr != nil {
					partErr = applyErr
					return
				}
			}

			if lastSeen >= targetEnd {
				delete(remaining, p.Partition)
			}
		})
		if partErr != nil {
			return result, partErr
		}
	}

	return result, nil
}

func (r *ReplayRunner) applyBatchWithRetry(
	ctx context.Context,
	records []*kgo.Record,
	dryRun bool,
	result *ReplayResult,
) error {
	eventsByTenant := make(map[uuid.UUID][]*domain.UsageEvent)
	var batchScanned, batchCorrupt int64
	for _, rec := range records {
		batchScanned++
		event, err := r.codec.Decode(rec.Value)
		if err != nil {
			batchCorrupt++
			r.logger.Warn("replay skipped corrupt record", zap.Int32("partition", rec.Partition), zap.Int64("offset", rec.Offset), zap.Error(err))
			continue
		}
		carrier := (*RecordHeaderCarrier)(&rec.Headers)
		if tp := carrier.Get(traceParentHeaderKey); tp != "" {
			event.TraceContext = tp
		}
		eventsByTenant[event.TenantID] = append(eventsByTenant[event.TenantID], event)
	}

	result.RecordsScanned += batchScanned
	result.CorruptSkipped += batchCorrupt

	if dryRun || len(eventsByTenant) == 0 {
		return nil
	}

	maxRetries := r.cfg.MaxConsumeRetries
	if maxRetries <= 0 {
		maxRetries = defaultReplayMax40001Runs
	}
	backoff := r.cfg.RetryBackoff
	if backoff <= 0 {
		backoff = DefaultRetryBackoff
	}
	maxBackoff := r.cfg.MaxRetryBackoff
	if maxBackoff <= 0 {
		maxBackoff = DefaultMaxRetryBackoff
	}

	var lastErr error
	for attempt := range maxRetries + 1 {
		if attempt > 0 {
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			backoff = min(backoff*partitionRetryBackoffFactor, maxBackoff)
		}

		dups, late, applied, txErr := r.applyReplayTx(ctx, eventsByTenant)
		if txErr == nil {
			result.DuplicatesSkipped += int64(dups)
			result.LateAdjusted += int64(late)
			result.RecordsApplied += applied
			return nil
		}
		lastErr = txErr
		if !IsSerializationConflict(txErr) {
			return txErr
		}
	}
	return fmt.Errorf("replay exceeded max retries (%d) on serialization conflict: %w", maxRetries, lastErr)
}

func (r *ReplayRunner) applyReplayTx(
	ctx context.Context,
	eventsByTenant map[uuid.UUID][]*domain.UsageEvent,
) (dups, late int, applied int64, err error) {
	tx, err := r.beginTx(ctx)
	if err != nil {
		return 0, 0, 0, wrapTxError("failed to begin replay tx", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var totalEvents int64
	for _, tenantID := range slices.SortedFunc(maps.Keys(eventsByTenant), uuid.UUID.Compare) {
		tenantEvents := eventsByTenant[tenantID]
		totalEvents += int64(len(tenantEvents))
		items := make([]consumedEvent, len(tenantEvents))
		for i, ev := range tenantEvents {
			items[i] = consumedEvent{event: ev}
		}
		d, l, tErr := applyTenantEventsTx(ctx, tx, r.store, tenantID, items)
		if tErr != nil {
			return 0, 0, 0, wrapTxError("replay failed processing tenant events", tErr)
		}
		dups += d
		late += l
	}

	if commitErr := tx.Commit(ctx); commitErr != nil {
		return 0, 0, 0, wrapTxError("failed to commit replay tx", commitErr)
	}
	return dups, late, totalEvents - int64(dups), nil
}

func (r *ReplayRunner) beginTx(ctx context.Context) (pgx.Tx, error) {
	if r.beginTxFunc != nil {
		return r.beginTxFunc(ctx)
	}
	if r.store.Pool() == nil {
		return nil, errors.New("replay store database pool is nil")
	}
	return r.store.Pool().BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
}
