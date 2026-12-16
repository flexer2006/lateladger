package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	dlqHeaderSourceTopic     = "dlq-source-topic"
	dlqHeaderSourcePartition = "dlq-source-partition"
	dlqHeaderSourceOffset    = "dlq-source-offset"
	dlqHeaderError           = "dlq-error"
	dlqHeaderTimestamp       = "dlq-timestamp"
	dlqMaxErrorBytes         = 512
	dlqDecimalBase           = 10
)

type DLQProducer interface {
	ProduceDLQ(ctx context.Context, rec *kgo.Record, cause error) error
	Close() error
}

type FranzDLQProducer struct {
	client produceClient
	topic  string
}

var _ DLQProducer = (*FranzDLQProducer)(nil)

func NewFranzDLQProducer(cfg ProducerConfig) (*FranzDLQProducer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid dlq producer config: %w", err)
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.DefaultProduceTopic(cfg.Topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.GzipCompression(), kgo.NoCompression()),
		kgo.ProduceRequestTimeout(cfg.RequestTimeout),
		kgo.RecordRetries(cfg.RecordRetries),
	}
	if cfg.ClientID != "" {
		opts = append(opts, kgo.ClientID(cfg.ClientID))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize kafka dlq producer client: %w", err)
	}
	return new(FranzDLQProducer{
		client: cl,
		topic:  cfg.Topic,
	}), nil
}

func (p *FranzDLQProducer) ProduceDLQ(ctx context.Context, rec *kgo.Record, cause error) error {
	if rec == nil {
		return errors.New("cannot publish nil record to dlq")
	}
	if p == nil || p.client == nil {
		return errors.New("dlq producer client is nil")
	}

	errText := "unknown error"
	if cause != nil {
		errText = cause.Error()
		if len(errText) > dlqMaxErrorBytes {
			errText = errText[:dlqMaxErrorBytes]
		}
	}

	headers := slices.Clone(rec.Headers)
	headers = append(headers,
		kgo.RecordHeader{Key: dlqHeaderSourceTopic, Value: []byte(rec.Topic)},
		kgo.RecordHeader{Key: dlqHeaderSourcePartition, Value: []byte(strconv.FormatInt(int64(rec.Partition), dlqDecimalBase))},
		kgo.RecordHeader{Key: dlqHeaderSourceOffset, Value: []byte(strconv.FormatInt(rec.Offset, dlqDecimalBase))},
		kgo.RecordHeader{Key: dlqHeaderError, Value: []byte(errText)},
		kgo.RecordHeader{Key: dlqHeaderTimestamp, Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
	)

	dlqRec := new(kgo.Record{
		Topic:   p.topic,
		Key:     slices.Clone(rec.Key),
		Value:   slices.Clone(rec.Value),
		Headers: headers,
	})
	if err := p.client.ProduceSync(ctx, dlqRec).FirstErr(); err != nil {
		return fmt.Errorf("failed producing dlq record for offset %d: %w", rec.Offset, err)
	}
	return nil
}

func (p *FranzDLQProducer) Close() error {
	if p != nil && p.client != nil {
		p.client.Close()
	}
	return nil
}
