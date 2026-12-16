package kafka

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

const (
	producerTracerName  = "lateledger.kafka.producer"
	produceSpanName     = "kafka.produce"
	uuidTextLen         = 36
	partitionKeySepByte = ':'
	partitionKeySepLen  = 1
)

type EventProducer interface {
	ProduceUsageEvent(ctx context.Context, event *domain.UsageEvent) error
	Flush(ctx context.Context) error
	Close() error
}

type produceClient interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
	Flush(ctx context.Context) error
	Close()
}

type FranzProducer struct {
	codec   EventCodec
	tracer  trace.Tracer
	client  produceClient
	metrics *telemetry.Metrics
	topic   string
}

var _ EventProducer = (*FranzProducer)(nil)

func (p *FranzProducer) SetMetrics(m *telemetry.Metrics) {
	p.metrics = m
}

func NewFranzProducer(cfg ProducerConfig, codec EventCodec) (*FranzProducer, error) {
	return newFranzProducerWithOpts(cfg, codec)
}

func newFranzProducerWithOpts(cfg ProducerConfig, codec EventCodec, extraOpts ...kgo.Opt) (*FranzProducer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid producer config: %w", err)
	}
	if codec == nil {
		codec = NewJSONCodec()
	}

	batchBytes := int32(DefaultBatchBytes)
	if cfg.BatchBytes > 0 && cfg.BatchBytes <= math.MaxInt32 {
		batchBytes = int32(cfg.BatchBytes)
	}

	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.DefaultProduceTopic(cfg.Topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProduceRequestTimeout(cfg.RequestTimeout),
		kgo.ProducerBatchCompression(kgo.GzipCompression(), kgo.NoCompression()),
		kgo.ProducerBatchMaxBytes(batchBytes),
		kgo.ProducerLinger(cfg.Linger),
		kgo.RecordRetries(cfg.RecordRetries),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	}
	if cfg.ClientID != "" {
		opts = append(opts, kgo.ClientID(cfg.ClientID))
	}
	opts = append(opts, extraOpts...)

	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize kafka producer client: %w", err)
	}

	return NewFranzProducerWithClient(cl, cfg.Topic, codec), nil
}

func NewFranzProducerWithClient(client *kgo.Client, topic string, codec EventCodec) *FranzProducer {
	var pClient produceClient
	if client != nil {
		pClient = client
	}
	return newFranzProducerWithTestClient(pClient, topic, codec)
}

func newFranzProducerWithTestClient(client produceClient, topic string, codec EventCodec) *FranzProducer {
	if codec == nil {
		codec = NewJSONCodec()
	}
	return new(FranzProducer{
		client: client,
		topic:  topic,
		codec:  codec,
		tracer: otel.Tracer(producerTracerName),
	})
}

func (p *FranzProducer) ProduceUsageEvent(ctx context.Context, event *domain.UsageEvent) (retErr error) {
	if event == nil {
		return errors.New("cannot produce nil usage event")
	}
	if p.client == nil {
		return errors.New("kafka producer client is nil")
	}

	start := time.Now()
	defer func() {
		p.metrics.RecordKafkaProduce(p.topic, time.Since(start), retErr)
	}()

	ctx, span := p.tracer.Start(ctx, produceSpanName, trace.WithSpanKind(trace.SpanKindProducer))
	defer span.End()

	payload, encErr := p.codec.Encode(event)
	if encErr != nil {
		return fmt.Errorf("failed to encode usage event: %w", encErr)
	}

	keyBuf := make([]byte, 0, uuidTextLen+partitionKeySepLen+len(event.AccountID))
	keyBuf, _ = event.TenantID.AppendText(keyBuf)
	keyBuf = append(keyBuf, partitionKeySepByte)
	keyBuf = append(keyBuf, event.AccountID...)

	record := new(kgo.Record{
		Topic:     p.topic,
		Key:       keyBuf,
		Value:     payload,
		Timestamp: event.ArrivalTime,
	})

	InjectTraceContext(ctx, &record.Headers)

	results := p.client.ProduceSync(ctx, record)
	if prodErr := results.FirstErr(); prodErr != nil {
		if errors.Is(prodErr, kgo.ErrClientClosed) {
			return fmt.Errorf("kafka producer client closed: %w", prodErr)
		}
		return fmt.Errorf("durable kafka write failed: %w", prodErr)
	}

	return nil
}

func (p *FranzProducer) Flush(ctx context.Context) error {
	if p.client == nil {
		return nil
	}
	if err := p.client.Flush(ctx); err != nil {
		if errors.Is(err, kgo.ErrClientClosed) {
			return nil
		}
		return fmt.Errorf("failed to flush kafka producer: %w", err)
	}
	return nil
}

func (p *FranzProducer) Close() error {
	if p.client != nil {
		p.client.Close()
	}
	return nil
}
