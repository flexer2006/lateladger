package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.uber.org/zap"

	"github.com/flexer2006/lateledger/internal/telemetry"
)

const (
	defaultAdminClientID = "lateledger-lag-checker"
	latestOffsetTS       = int64(-1)
	consumerReplicaID    = int32(-1)
)

var (
	errAdminEmptyBrokers = errors.New("kafka admin brokers list must not be empty")
	errAdminEmptyTopic   = errors.New("kafka admin topic must not be empty")
	errAdminEmptyGroup   = errors.New("kafka admin consumer group must not be empty")
	errNilAdminClient    = errors.New("kafka admin lag checker client is nil")
)

type AdminConfig struct {
	Topic          string        `json:"topic"`
	ConsumerGroup  string        `json:"consumer_group"`
	ClientID       string        `json:"client_id"`
	Brokers        []string      `json:"brokers"`
	RequestTimeout time.Duration `json:"request_timeout"`
}

func DefaultAdminConfig() AdminConfig {
	return AdminConfig{
		Topic:          DefaultTopic,
		ConsumerGroup:  DefaultConsumerGroup,
		ClientID:       defaultAdminClientID,
		RequestTimeout: DefaultRequestTimeout,
	}
}

func (c *AdminConfig) Validate() error {
	for _, check := range [...]struct {
		err error
		bad bool
	}{
		{bad: len(c.Brokers) == 0, err: errAdminEmptyBrokers},
		{bad: c.Topic == "", err: errAdminEmptyTopic},
		{bad: c.ConsumerGroup == "", err: errAdminEmptyGroup},
	} {
		if check.bad {
			return check.err
		}
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = DefaultRequestTimeout
	}
	return nil
}

type lagAdminClient interface {
	Request(ctx context.Context, req kmsg.Request) (kmsg.Response, error)
	Close()
}

type AdminLagChecker struct {
	client         lagAdminClient
	logger         *zap.Logger
	metrics        *telemetry.Metrics
	topic          string
	group          string
	requestTimeout time.Duration
	ownsClient     bool
}

func NewAdminLagChecker(cfg AdminConfig, logger *zap.Logger) (*AdminLagChecker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid kafka admin config: %w", err)
	}
	if logger == nil {
		logger = zap.NewNop()
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
	}
	if cfg.ClientID != "" {
		opts = append(opts, kgo.ClientID(cfg.ClientID))
	}

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create kafka admin lag checker client: %w", err)
	}

	checker := newAdminLagCheckerWithRequester(cl, cfg.Topic, cfg.ConsumerGroup, cfg.RequestTimeout, logger)
	checker.ownsClient = true
	return checker, nil
}

func NewAdminLagCheckerWithClient(cl *kgo.Client, topic, group string, logger *zap.Logger) *AdminLagChecker {
	var client lagAdminClient
	if cl != nil {
		client = cl
	}
	return newAdminLagCheckerWithRequester(client, topic, group, DefaultRequestTimeout, logger)
}

func newAdminLagCheckerWithRequester(
	client lagAdminClient,
	topic, group string,
	timeout time.Duration,
	logger *zap.Logger,
) *AdminLagChecker {
	if logger == nil {
		logger = zap.NewNop()
	}
	if timeout <= 0 {
		timeout = DefaultRequestTimeout
	}
	return new(AdminLagChecker{
		client:         client,
		logger:         logger,
		topic:          topic,
		group:          group,
		requestTimeout: timeout,
	})
}

func (a *AdminLagChecker) SetMetrics(m *telemetry.Metrics) {
	a.metrics = m
}

func (a *AdminLagChecker) Close() error {
	if a != nil && a.ownsClient && a.client != nil {
		a.client.Close()
	}
	return nil
}

func (a *AdminLagChecker) GetConsumerLag(ctx context.Context) (int64, error) {
	if a == nil || a.client == nil {
		return 0, errNilAdminClient
	}
	if a.topic == "" {
		return 0, errAdminEmptyTopic
	}
	if a.group == "" {
		return 0, errAdminEmptyGroup
	}

	reqCtx, cancel := context.WithTimeout(ctx, a.requestTimeout)
	defer cancel()

	partitions, err := a.fetchTopicPartitions(reqCtx)
	if err != nil {
		return 0, err
	}
	if len(partitions) == 0 {
		return 0, nil
	}

	endOffsets, err := a.fetchEndOffsets(reqCtx, partitions)
	if err != nil {
		return 0, err
	}

	committedOffsets, err := a.fetchCommittedOffsets(reqCtx, partitions)
	if err != nil {
		return 0, err
	}

	var totalLag int64
	for _, part := range partitions {
		endOff := endOffsets[part]
		committedOff, hasCommitted := committedOffsets[part]
		var partLag int64
		if !hasCommitted || committedOff < 0 {
			partLag = max(endOff, 0)
		} else {
			partLag = max(endOff-committedOff, 0)
		}
		a.metrics.SetKafkaConsumerLag(a.topic, strconv.Itoa(int(part)), partLag)
		totalLag += partLag
	}

	return totalLag, nil
}

func (a *AdminLagChecker) fetchTopicPartitions(ctx context.Context) ([]int32, error) {
	return fetchTopicPartitionsWithClient(ctx, a.client, a.topic)
}

func fetchTopicPartitionsWithClient(ctx context.Context, client lagAdminClient, topic string) ([]int32, error) {
	req := kmsg.NewPtrMetadataRequest()
	topicReq := kmsg.NewMetadataRequestTopic()
	topicReq.Topic = new(topic)
	req.Topics = []kmsg.MetadataRequestTopic{topicReq}

	resp, err := client.Request(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("kafka metadata request failed: %w", err)
	}
	metaResp, ok := resp.(*kmsg.MetadataResponse)
	if !ok || metaResp == nil {
		return nil, errors.New("unexpected kafka metadata response type")
	}

	for _, t := range metaResp.Topics {
		if t.Topic == nil || *t.Topic != topic {
			continue
		}
		if kErr := kerr.ErrorForCode(t.ErrorCode); kErr != nil {
			return nil, fmt.Errorf("kafka metadata error for topic %s: %w", topic, kErr)
		}
		parts := make([]int32, 0, len(t.Partitions))
		for _, p := range t.Partitions {
			if kErr := kerr.ErrorForCode(p.ErrorCode); kErr != nil {
				return nil, fmt.Errorf("kafka metadata partition %d error: %w", p.Partition, kErr)
			}
			parts = append(parts, p.Partition)
		}
		slices.Sort(parts)
		return parts, nil
	}
	return nil, nil
}

func (a *AdminLagChecker) fetchEndOffsets(ctx context.Context, partitions []int32) (map[int32]int64, error) {
	return fetchTopicOffsetsByTimestamp(ctx, a.client, a.topic, partitions, latestOffsetTS)
}

func (a *AdminLagChecker) fetchCommittedOffsets(ctx context.Context, partitions []int32) (map[int32]int64, error) {
	req := kmsg.NewPtrOffsetFetchRequest()
	req.Group = a.group
	topicReq := kmsg.NewOffsetFetchRequestTopic()
	topicReq.Topic = a.topic
	topicReq.Partitions = slices.Clone(partitions)
	req.Topics = []kmsg.OffsetFetchRequestTopic{topicReq}

	resp, err := a.client.Request(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("kafka offset fetch request failed: %w", err)
	}
	fetchResp, ok := resp.(*kmsg.OffsetFetchResponse)
	if !ok || fetchResp == nil {
		return nil, errors.New("unexpected kafka offset fetch response type")
	}
	if kErr := kerr.ErrorForCode(fetchResp.ErrorCode); kErr != nil {
		return nil, fmt.Errorf("kafka offset fetch group %s error: %w", a.group, kErr)
	}

	committed := make(map[int32]int64, len(partitions))
	if len(fetchResp.Groups) > 0 {
		for _, g := range fetchResp.Groups {
			if g.Group != a.group && g.Group != "" {
				continue
			}
			if kErr := kerr.ErrorForCode(g.ErrorCode); kErr != nil {
				return nil, fmt.Errorf("kafka offset fetch group %s error: %w", a.group, kErr)
			}
			for _, t := range g.Topics {
				if t.Topic != a.topic {
					continue
				}
				for _, p := range t.Partitions {
					if kErr := kerr.ErrorForCode(p.ErrorCode); kErr != nil {
						return nil, fmt.Errorf("kafka offset fetch partition %d error: %w", p.Partition, kErr)
					}
					committed[p.Partition] = p.Offset
				}
			}
		}
		return committed, nil
	}

	for _, t := range fetchResp.Topics {
		if t.Topic != a.topic {
			continue
		}
		for _, p := range t.Partitions {
			if kErr := kerr.ErrorForCode(p.ErrorCode); kErr != nil {
				return nil, fmt.Errorf("kafka offset fetch partition %d error: %w", p.Partition, kErr)
			}
			committed[p.Partition] = p.Offset
		}
	}
	return committed, nil
}

func fetchTopicOffsetsByTimestamp(
	ctx context.Context,
	client lagAdminClient,
	topic string,
	partitions []int32,
	timestampMillis int64,
) (map[int32]int64, error) {
	req := kmsg.NewPtrListOffsetsRequest()
	req.ReplicaID = consumerReplicaID
	req.IsolationLevel = 0
	topicReq := kmsg.NewListOffsetsRequestTopic()
	topicReq.Topic = topic
	topicReq.Partitions = make([]kmsg.ListOffsetsRequestTopicPartition, len(partitions))
	for i, part := range partitions {
		p := kmsg.NewListOffsetsRequestTopicPartition()
		p.Partition = part
		p.Timestamp = timestampMillis
		topicReq.Partitions[i] = p
	}
	req.Topics = []kmsg.ListOffsetsRequestTopic{topicReq}

	resp, err := client.Request(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("kafka list offsets request failed: %w", err)
	}
	listResp, ok := resp.(*kmsg.ListOffsetsResponse)
	if !ok || listResp == nil {
		return nil, errors.New("unexpected kafka list offsets response type")
	}

	offsets := make(map[int32]int64, len(partitions))
	for _, t := range listResp.Topics {
		if t.Topic != topic {
			continue
		}
		for _, p := range t.Partitions {
			if kErr := kerr.ErrorForCode(p.ErrorCode); kErr != nil {
				return nil, fmt.Errorf("kafka list offsets partition %d error: %w", p.Partition, kErr)
			}
			offsets[p.Partition] = p.Offset
		}
	}
	return offsets, nil
}
