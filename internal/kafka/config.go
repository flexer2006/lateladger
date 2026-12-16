package kafka

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultBrokerHost        = "localhost"
	DefaultBrokerPort        = 9092
	DefaultTopic             = "lateledger.usage.events.v1"
	DefaultProducerClientID  = "lateledger-producer"
	DefaultConsumerClientID  = "lateledger-consumer"
	DefaultConsumerGroup     = "lateledger-consumer-group-v1"
	RequiredAcksAll          = -1
	RequiredAcksLeader       = 1
	RequiredAcksNone         = 0
	DefaultProducerLinger    = time.Duration(0)
	DefaultBatchBytes        = 64 * 1024
	DefaultRequestTimeout    = 5 * time.Second
	DefaultRecordRetries     = 100
	DefaultConsumerBatchSize = 500
	DefaultPollTimeout       = 50 * time.Millisecond
	DefaultCommitTimeout     = 5 * time.Second
	DefaultDrainGracePeriod  = 15 * time.Second
	DefaultMaxConsumeRetries = 5
	DefaultRetryBackoff      = 50 * time.Millisecond
	DefaultMaxRetryBackoff   = 1 * time.Second

	acksKeywordAll    = "all"
	acksKeywordLeader = "leader"
	acksKeywordNone   = "none"
	acksStringAll     = "-1"
	acksStringLeader  = "1"
	acksStringNone    = "0"
)

var (
	errProducerEmptyBrokers    = errors.New("kafka producer brokers list must not be empty")
	errProducerEmptyTopic      = errors.New("kafka producer topic must not be empty")
	errConsumerEmptyBrokers    = errors.New("kafka consumer brokers list must not be empty")
	errConsumerEmptyTopic      = errors.New("kafka consumer topic must not be empty")
	errConsumerEmptyGroup      = errors.New("kafka consumer group must not be empty")
	errConsumerBadBatchSize    = errors.New("kafka consumer batch_size must be positive")
	errConsumerNegativeRetries = errors.New("kafka consumer max_consume_retries must be non-negative")
)

func ParseRequiredAcks(raw string) (int, error) {
	trimmed := strings.TrimSpace(raw)
	switch strings.ToLower(trimmed) {
	case "", acksKeywordAll, acksStringAll:
		return RequiredAcksAll, nil
	case acksKeywordLeader, acksStringLeader:
		return RequiredAcksLeader, nil
	case acksKeywordNone, acksStringNone:
		return RequiredAcksNone, nil
	default:
		n, err := strconv.Atoi(trimmed)
		if err != nil {
			return 0, fmt.Errorf("invalid kafka producer_acks %q: %w", raw, err)
		}
		return n, nil
	}
}

type ProducerConfig struct {
	Topic          string        `json:"topic"`
	ClientID       string        `json:"client_id"`
	Brokers        []string      `json:"brokers"`
	RequiredAcks   int           `json:"required_acks"`
	Linger         time.Duration `json:"linger"`
	BatchBytes     int           `json:"batch_bytes"`
	RequestTimeout time.Duration `json:"request_timeout"`
	RecordRetries  int           `json:"record_retries"`
}

func DefaultProducerConfig() ProducerConfig {
	return ProducerConfig{
		Brokers:        []string{net.JoinHostPort(DefaultBrokerHost, strconv.Itoa(DefaultBrokerPort))},
		Topic:          DefaultTopic,
		ClientID:       DefaultProducerClientID,
		RequiredAcks:   RequiredAcksAll,
		Linger:         DefaultProducerLinger,
		BatchBytes:     DefaultBatchBytes,
		RequestTimeout: DefaultRequestTimeout,
		RecordRetries:  DefaultRecordRetries,
	}
}

func (c *ProducerConfig) Validate() error {
	for _, check := range [...]struct {
		err error
		bad bool
	}{
		{bad: len(c.Brokers) == 0, err: errProducerEmptyBrokers},
		{bad: c.Topic == "", err: errProducerEmptyTopic},
	} {
		if check.bad {
			return check.err
		}
	}
	if c.RequiredAcks != RequiredAcksAll {
		return fmt.Errorf("kafka producer required_acks must be %d (acks=%s) for INV-03, got %d", RequiredAcksAll, acksKeywordAll, c.RequiredAcks)
	}
	if c.RequestTimeout <= 0 {
		c.RequestTimeout = DefaultRequestTimeout
	}
	return nil
}

type ConsumerConfig struct {
	Topic             string        `json:"topic"`
	ConsumerGroup     string        `json:"consumer_group"`
	ClientID          string        `json:"client_id"`
	DLQTopic          string        `json:"dlq_topic"`
	Brokers           []string      `json:"brokers"`
	BatchSize         int           `json:"batch_size"`
	MaxConsumeRetries int           `json:"max_consume_retries"`
	PollTimeout       time.Duration `json:"poll_timeout"`
	CommitTimeout     time.Duration `json:"commit_timeout"`
	DrainGracePeriod  time.Duration `json:"drain_grace_period"`
	RetryBackoff      time.Duration `json:"retry_backoff"`
	MaxRetryBackoff   time.Duration `json:"max_retry_backoff"`
}

func DefaultConsumerConfig() ConsumerConfig {
	return ConsumerConfig{
		Brokers:           []string{net.JoinHostPort(DefaultBrokerHost, strconv.Itoa(DefaultBrokerPort))},
		Topic:             DefaultTopic,
		ConsumerGroup:     DefaultConsumerGroup,
		ClientID:          DefaultConsumerClientID,
		BatchSize:         DefaultConsumerBatchSize,
		MaxConsumeRetries: DefaultMaxConsumeRetries,
		PollTimeout:       DefaultPollTimeout,
		CommitTimeout:     DefaultCommitTimeout,
		DrainGracePeriod:  DefaultDrainGracePeriod,
		RetryBackoff:      DefaultRetryBackoff,
		MaxRetryBackoff:   DefaultMaxRetryBackoff,
	}
}

func (c *ConsumerConfig) Validate() error {
	for _, check := range [...]struct {
		err error
		bad bool
	}{
		{bad: len(c.Brokers) == 0, err: errConsumerEmptyBrokers},
		{bad: c.Topic == "", err: errConsumerEmptyTopic},
		{bad: c.ConsumerGroup == "", err: errConsumerEmptyGroup},
		{bad: c.BatchSize <= 0, err: errConsumerBadBatchSize},
		{bad: c.MaxConsumeRetries < 0, err: errConsumerNegativeRetries},
	} {
		if check.bad {
			return check.err
		}
	}
	for _, d := range [...]struct {
		dst      *time.Duration
		fallback time.Duration
	}{
		{dst: &c.PollTimeout, fallback: DefaultPollTimeout},
		{dst: &c.CommitTimeout, fallback: DefaultCommitTimeout},
		{dst: &c.DrainGracePeriod, fallback: DefaultDrainGracePeriod},
		{dst: &c.RetryBackoff, fallback: DefaultRetryBackoff},
		{dst: &c.MaxRetryBackoff, fallback: DefaultMaxRetryBackoff},
	} {
		if *d.dst <= 0 {
			*d.dst = d.fallback
		}
	}
	return nil
}
