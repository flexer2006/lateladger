package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"

	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

const (
	sqlStateCheckViolation      = "23514"
	sqlStateInvalidTextRepr     = "22P02"
	sqlStateNumericOutOfRange   = "22003"
	dlqSendTimeoutFallback      = 5 * time.Second
	retryBackoffExponentCap     = 30
	partitionRetryBackoffFactor = 2
)

type PoolProvider interface {
	Pool() *pgxpool.Pool
}

type consumerClient interface {
	PollRecords(ctx context.Context, maxPollRecords int) kgo.Fetches
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	SetOffsets(setOffsets map[string]map[int32]kgo.EpochOffset)
	AllowRebalance()
	Close()
}

type topicPartition struct {
	topic     string
	partition int32
}

type FranzConsumer struct {
	repo           PoolProvider
	client         consumerClient
	dlq            DLQProducer
	processor      *BatchProcessor
	logger         *zap.Logger
	metrics        *telemetry.Metrics
	stopCh, doneCh chan struct{}
	pollCancel     context.CancelFunc
	cfg            ConsumerConfig
	stopOnce       sync.Once
	cancelMu       sync.Mutex
	ownsDLQ        bool
}

func (c *FranzConsumer) SetMetrics(m *telemetry.Metrics) {
	c.metrics = m
}

func NewConsumer(cfg ConsumerConfig, repo PoolProvider, processor *BatchProcessor, logger *zap.Logger) (*FranzConsumer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid consumer config: %w", err)
	}
	if logger == nil {
		logger = zap.NewNop()
	}

	fc := new(FranzConsumer{
		cfg:       cfg,
		processor: processor,
		repo:      repo,
		logger:    logger,
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
	})

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumerGroup(cfg.ConsumerGroup),
		kgo.FetchMaxWait(cfg.PollTimeout),
		kgo.RebalanceTimeout(cfg.DrainGracePeriod),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(fc.onPartitionsAssigned),
		kgo.OnPartitionsRevoked(fc.onPartitionsRevoked),
		kgo.OnPartitionsLost(fc.onPartitionsLost),
	}
	if cfg.ClientID != "" {
		opts = append(opts, kgo.ClientID(cfg.ClientID))
	}

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka consumer client: %w", err)
	}
	fc.client = cl

	if cfg.DLQTopic != "" {
		dlqCfg := DefaultProducerConfig()
		dlqCfg.Brokers = cfg.Brokers
		dlqCfg.Topic = cfg.DLQTopic
		if cfg.ClientID != "" {
			dlqCfg.ClientID = cfg.ClientID + "-dlq"
		}
		dlqProd, dlqErr := NewFranzDLQProducer(dlqCfg)
		if dlqErr != nil {
			cl.Close()
			return nil, fmt.Errorf("failed to initialize consumer dlq producer: %w", dlqErr)
		}
		fc.dlq = dlqProd
		fc.ownsDLQ = true
	}

	return fc, nil
}

func NewConsumerWithClient(cl *kgo.Client, cfg ConsumerConfig, repo PoolProvider, processor *BatchProcessor, logger *zap.Logger) *FranzConsumer {
	if logger == nil {
		logger = zap.NewNop()
	}
	var cClient consumerClient
	if cl != nil {
		cClient = cl
	}
	return new(FranzConsumer{
		client:    cClient,
		processor: processor,
		cfg:       cfg,
		repo:      repo,
		logger:    logger,
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
	})
}

type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type offsetSetter interface {
	SetOffsets(setOffsets map[string]map[int32]kgo.EpochOffset)
}

func (c *FranzConsumer) onPartitionsAssigned(ctx context.Context, cl *kgo.Client, assigned map[string][]int32) {
	if c.repo == nil || c.repo.Pool() == nil {
		return
	}
	var setter offsetSetter
	if cl != nil {
		setter = cl
	}
	c.assignPartitions(ctx, c.repo.Pool(), setter, assigned)
}

func (c *FranzConsumer) assignPartitions(ctx context.Context, querier rowQuerier, setter offsetSetter, assigned map[string][]int32) {
	if querier == nil {
		return
	}
	for _, part := range assigned[c.cfg.Topic] {
		var token, lastOffset int64
		err := querier.QueryRow(ctx, postgres.AnnotateSQL(ctx, upsertFencingTokenSQL), c.cfg.ConsumerGroup, c.cfg.Topic, part).Scan(&token, &lastOffset)
		if err != nil {
			telemetry.LoggerWithContext(ctx, c.logger).Error("failed bumping fencing token on assignment", zap.Int32("partition", part), zap.Error(err))
			continue
		}

		if c.processor != nil {
			c.processor.SetPartitionFencingToken(part, token)
		}

		if lastOffset >= 0 && setter != nil {
			setter.SetOffsets(map[string]map[int32]kgo.EpochOffset{
				c.cfg.Topic: {part: kgo.EpochOffset{Offset: lastOffset + 1}},
			})
		}
	}
}

func (c *FranzConsumer) onPartitionsRevoked(ctx context.Context, _ *kgo.Client, revoked map[string][]int32) {
	telemetry.LoggerWithContext(ctx, c.logger).Info("partitions revoked", zap.Any("partitions", revoked))
}

func (c *FranzConsumer) onPartitionsLost(ctx context.Context, _ *kgo.Client, lost map[string][]int32) {
	telemetry.LoggerWithContext(ctx, c.logger).Warn("partitions lost during rebalance", zap.Any("partitions", lost))
}

func (c *FranzConsumer) Start(ctx context.Context) error {
	defer close(c.doneCh)
	log := telemetry.LoggerWithContext(ctx, c.logger)

	pollCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	c.cancelMu.Lock()
	c.pollCancel = cancel
	c.cancelMu.Unlock()

	retryCounts := make(map[topicPartition]int)

	for {
		select {
		case <-ctx.Done():
			log.Info("shutdown signal received; draining consumer loop")
			return c.drainAndClose()
		case <-c.stopCh:
			return c.drainAndClose()
		default:
		}

		if c.client == nil {
			return nil
		}

		fetches := c.client.PollRecords(pollCtx, c.cfg.BatchSize)
		if fetches.IsClientClosed() || errors.Is(fetches.Err0(), kgo.ErrClientClosed) || pollCtx.Err() != nil {
			c.client.AllowRebalance()
			return c.drainAndClose()
		}

		clientClosed := false
		fetches.EachError(func(topic string, partition int32, err error) {
			if errors.Is(err, kgo.ErrClientClosed) {
				clientClosed = true
				return
			}
			log.Error("kafka poll error", zap.String("topic", topic), zap.Int32("partition", partition), zap.Error(err))
		})
		if clientClosed {
			c.client.AllowRebalance()
			return c.drainAndClose()
		}

		var fatalErr error
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if fatalErr != nil || len(p.Records) == 0 {
				return
			}
			if p.Err != nil {
				c.rewindPartition(p.Topic, p.Partition, p.Records[0].Offset)
				return
			}
			if procErr := c.processPartition(ctx, log, p, retryCounts); procErr != nil {
				if errors.Is(procErr, ErrZombieConsumer) || errors.Is(procErr, context.Canceled) {
					return
				}
				fatalErr = procErr
			}
		})

		c.client.AllowRebalance()
		if fatalErr != nil {
			_ = c.drainAndClose()
			return fatalErr
		}
	}
}

func (c *FranzConsumer) processPartition(
	ctx context.Context,
	log *zap.Logger,
	p kgo.FetchTopicPartition,
	retryCounts map[topicPartition]int,
) error {
	partition := p.Partition
	recs := p.Records

	tp := topicPartition{topic: p.Topic, partition: partition}
	if c.processor == nil {
		delete(retryCounts, tp)
		c.commitBatch(ctx, p.Topic, partition, p.HighWatermark, recs[len(recs)-1])
		return nil
	}

	err := c.processor.ProcessPartitionBatch(ctx, partition, recs)
	if err == nil {
		delete(retryCounts, tp)
		c.commitBatch(ctx, p.Topic, partition, p.HighWatermark, recs[len(recs)-1])
		return nil
	}

	if ctx.Err() != nil {
		c.rewindPartition(p.Topic, partition, recs[0].Offset)
		return ctx.Err()
	}

	if errors.Is(err, ErrZombieConsumer) {
		c.rewindPartition(p.Topic, partition, recs[0].Offset)
		log.Warn("zombie consumer superseded; rewound partition without committing",
			zap.String("topic", p.Topic), zap.Int32("partition", partition), zap.Int64("rewind_offset", recs[0].Offset), zap.Error(err))
		return err
	}

	if errors.Is(err, ErrCorruptRecord) && c.dlq != nil {
		return c.isolatePoisonBatch(ctx, log, p, retryCounts)
	}

	return c.handleRetryableFailure(ctx, log, p, recs[0].Offset, err, retryCounts)
}

func (c *FranzConsumer) isolatePoisonBatch(
	ctx context.Context,
	log *zap.Logger,
	p kgo.FetchTopicPartition,
	retryCounts map[topicPartition]int,
) error {
	tp := topicPartition{topic: p.Topic, partition: p.Partition}
	for _, rec := range p.Records {
		rErr := c.processor.ProcessPartitionBatch(ctx, p.Partition, []*kgo.Record{rec})
		if rErr == nil {
			delete(retryCounts, tp)
			c.commitBatch(ctx, p.Topic, p.Partition, p.HighWatermark, rec)
			continue
		}
		if ctx.Err() != nil {
			c.rewindPartition(p.Topic, p.Partition, rec.Offset)
			return ctx.Err()
		}
		if errors.Is(rErr, ErrZombieConsumer) {
			c.rewindPartition(p.Topic, p.Partition, rec.Offset)
			log.Warn("zombie consumer superseded during poison isolation; rewound partition",
				zap.String("topic", p.Topic), zap.Int32("partition", p.Partition), zap.Int64("rewind_offset", rec.Offset), zap.Error(rErr))
			return rErr
		}
		if isPermanentDataError(rErr) {
			if dlqErr := c.sendToDLQ(ctx, rec, rErr); dlqErr != nil {
				return c.handleRetryableFailure(ctx, log, p, rec.Offset, dlqErr, retryCounts)
			}
			log.Warn("routed poison record to dlq and committed offset",
				zap.String("topic", p.Topic), zap.Int32("partition", p.Partition), zap.Int64("offset", rec.Offset), zap.Error(rErr))
			delete(retryCounts, tp)
			c.commitBatch(ctx, p.Topic, p.Partition, p.HighWatermark, rec)
			continue
		}
		return c.handleRetryableFailure(ctx, log, p, rec.Offset, rErr, retryCounts)
	}
	return nil
}

func (c *FranzConsumer) handleRetryableFailure(
	ctx context.Context,
	log *zap.Logger,
	p kgo.FetchTopicPartition,
	rewindOffset int64,
	err error,
	retryCounts map[topicPartition]int,
) error {
	c.rewindPartition(p.Topic, p.Partition, rewindOffset)
	tp := topicPartition{topic: p.Topic, partition: p.Partition}
	retryCounts[tp]++
	attempt := retryCounts[tp]
	maxRetries := c.effectiveMaxRetries()

	if !IsSerializationConflict(err) && c.dlq != nil && isPermanentDataError(err) {
		return c.isolatePoisonBatch(ctx, log, p, retryCounts)
	}

	log.Error("batch processing failed; rewound partition cursor without committing offset",
		zap.String("topic", p.Topic), zap.Int32("partition", p.Partition),
		zap.Int64("rewind_offset", rewindOffset), zap.Int("attempt", attempt),
		zap.Int("max_retries", maxRetries), zap.Bool("serialization_conflict", IsSerializationConflict(err)),
		zap.Error(err))

	if attempt > maxRetries {
		return fmt.Errorf("partition %s[%d] exceeded max consume retries (%d): %w", p.Topic, p.Partition, maxRetries, err)
	}

	c.waitBackoff(ctx, c.retryBackoffForAttempt(attempt))
	return nil
}

func (c *FranzConsumer) sendToDLQ(ctx context.Context, rec *kgo.Record, cause error) error {
	timeout := c.cfg.CommitTimeout
	if timeout <= 0 {
		timeout = dlqSendTimeoutFallback
	}
	dlqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return c.dlq.ProduceDLQ(dlqCtx, rec, cause)
}

func (c *FranzConsumer) commitBatch(ctx context.Context, topic string, partition int32, highWatermark int64, lastRecord *kgo.Record) {
	if highWatermark > 0 {
		lag := max(highWatermark-(lastRecord.Offset+1), 0)
		c.metrics.SetKafkaConsumerLag(topic, strconv.Itoa(int(partition)), lag)
	}

	commitTimeout := c.cfg.CommitTimeout
	if commitTimeout <= 0 {
		commitTimeout = DefaultCommitTimeout
	}
	commitCtx, commitCancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	if commitErr := c.client.CommitRecords(commitCtx, lastRecord); commitErr != nil {
		telemetry.LoggerWithContext(commitCtx, c.logger).Warn("kafka offset commit post-db commit failed",
			zap.Int32("partition", partition), zap.Int64("offset", lastRecord.Offset+1), zap.Error(commitErr))
	}
	commitCancel()
}

func (c *FranzConsumer) rewindPartition(topic string, partition int32, offset int64) {
	if c.client == nil || offset < 0 {
		return
	}
	c.client.SetOffsets(map[string]map[int32]kgo.EpochOffset{
		topic: {
			partition: {
				Offset: offset,
				Epoch:  -1,
			},
		},
	})
}

func (c *FranzConsumer) effectiveMaxRetries() int {
	if c.cfg.MaxConsumeRetries > 0 {
		return c.cfg.MaxConsumeRetries
	}
	return DefaultMaxConsumeRetries
}

func (c *FranzConsumer) retryBackoffForAttempt(attempt int) time.Duration {
	base := c.cfg.RetryBackoff
	if base <= 0 {
		base = DefaultRetryBackoff
	}
	maxBackoff := c.cfg.MaxRetryBackoff
	if maxBackoff <= 0 {
		maxBackoff = DefaultMaxRetryBackoff
	}
	shift := min(max(attempt-1, 0), retryBackoffExponentCap)
	backoff := base << shift
	if backoff <= 0 || backoff > maxBackoff {
		return maxBackoff
	}
	return backoff
}

func (c *FranzConsumer) waitBackoff(ctx context.Context, backoff time.Duration) {
	if backoff <= 0 {
		return
	}
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-c.stopCh:
	case <-timer.C:
	}
}

func isPermanentDataError(err error) bool {
	if errors.Is(err, ErrCorruptRecord) {
		return true
	}
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok || pgErr == nil {
		return false
	}
	switch pgErr.SQLState() {
	case sqlStateCheckViolation, sqlStateInvalidTextRepr, sqlStateNumericOutOfRange:
		return true
	default:
		return false
	}
}

func (c *FranzConsumer) drainAndClose() error {
	if c.ownsDLQ && c.dlq != nil {
		_ = c.dlq.Close()
	}
	if c.client == nil {
		return nil
	}
	c.client.AllowRebalance()
	c.client.Close()
	return nil
}

func (c *FranzConsumer) Stop() error {
	c.stopOnce.Do(func() {
		c.cancelMu.Lock()
		if c.pollCancel != nil {
			c.pollCancel()
		}
		c.cancelMu.Unlock()
		close(c.stopCh)
	})
	<-c.doneCh
	return nil
}
