package kafka

import (
	"context"
	"errors"
	"strings"
	"testing"
	"uuid"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

type fakeProduceClient struct {
	syncErr  error
	flushErr error
	records  []*kgo.Record
	flushed  int
	closed   bool
}

func (f *fakeProduceClient) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	f.records = append(f.records, rs...)
	results := make(kgo.ProduceResults, len(rs))
	for i, r := range rs {
		results[i] = kgo.ProduceResult{Record: r, Err: f.syncErr}
	}
	return results
}

func (f *fakeProduceClient) Flush(_ context.Context) error {
	f.flushed++
	return f.flushErr
}

func (f *fakeProduceClient) Close() {
	f.closed = true
}

func TestFranzProducer_ProduceUsageEvent_Errors(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		event *domain.UsageEvent
		name  string
	}{
		{
			name:  "nil_event",
			event: nil,
		},
		{
			name:  "nil_client",
			event: new(domain.UsageEvent{EventID: "evt-synth-001"}),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			producer := NewFranzProducerWithClient(nil, synthTopicName, nil)
			if err := producer.ProduceUsageEvent(t.Context(), tc.event); err == nil {
				t.Fatal("expected error producing usage event, got nil")
			}
		})
	}
}

func TestFranzProducer_Lifecycle(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		run  func(*testing.T, *FranzProducer) error
		name string
	}{
		{
			name: "flush_nil_client",
			run: func(t *testing.T, p *FranzProducer) error {
				t.Helper()
				return p.Flush(t.Context())
			},
		},
		{
			name: "close_nil_client",
			run: func(_ *testing.T, p *FranzProducer) error {
				return p.Close()
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			producer := NewFranzProducerWithClient(nil, synthTopicName, nil)
			if err := tc.run(t, producer); err != nil {
				t.Fatalf("unexpected lifecycle error: %v", err)
			}
		})
	}
}

func TestNewFranzProducer_InvalidConfig(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		mutate func(*ProducerConfig)
		name   string
	}{
		{
			name: "empty_topic",
			mutate: func(c *ProducerConfig) {
				c.Topic = ""
			},
		},
		{
			name: "empty_brokers",
			mutate: func(c *ProducerConfig) {
				c.Brokers = nil
			},
		},
		{
			name: "invalid_required_acks",
			mutate: func(c *ProducerConfig) {
				c.RequiredAcks = RequiredAcksLeader
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := DefaultProducerConfig()
			tc.mutate(&cfg)

			if _, err := NewFranzProducer(cfg, nil); err == nil {
				t.Fatal("expected error for invalid producer config, got nil")
			}
		})
	}
}

func TestNewFranzProducer_ValidDefaultConfig(t *testing.T) {
	t.Parallel()

	p, err := NewFranzProducer(DefaultProducerConfig(), nil)
	if err != nil {
		t.Fatalf("NewFranzProducer(DefaultProducerConfig()) failed: %v", err)
	}
	if closeErr := p.Close(); closeErr != nil {
		t.Fatalf("producer.Close() failed: %v", closeErr)
	}
}

func TestFranzProducer_ProduceUsageEvent_And_Flush_Paths(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	ev := new(domain.UsageEvent{
		TenantID:       tenantID,
		EventID:        "evt-prod-01",
		AccountID:      "acct-prod-01",
		MeterID:        "meter-prod-01",
		Amount:         250,
		IdempotencyKey: "idem-prod-01",
		EventTime:      synthEpoch,
		ArrivalTime:    synthEpoch,
		Metadata:       `{"tier":"pro"}`,
	})

	t.Run("happy_path_key_and_metrics", func(t *testing.T) {
		t.Parallel()

		fakeCl := new(fakeProduceClient)
		reg := prometheus.NewRegistry()
		m := telemetry.NewMetrics(reg)
		p := newFranzProducerWithTestClient(fakeCl, synthTopicName, nil)
		p.SetMetrics(m)

		if err := p.ProduceUsageEvent(t.Context(), ev); err != nil {
			t.Fatalf("ProduceUsageEvent failed: %v", err)
		}
		if len(fakeCl.records) != 1 {
			t.Fatalf("expected 1 produced record, got %d", len(fakeCl.records))
		}
		wantKey := tenantID.String() + ":acct-prod-01"
		if gotKey := string(fakeCl.records[0].Key); gotKey != wantKey {
			t.Fatalf("partition key = %q, want %q", gotKey, wantKey)
		}
		if err := p.Flush(t.Context()); err != nil {
			t.Fatalf("Flush failed: %v", err)
		}
		if fakeCl.flushed != 1 {
			t.Fatalf("expected 1 flush, got %d", fakeCl.flushed)
		}
		if closeErr := p.Close(); closeErr != nil || !fakeCl.closed {
			t.Fatalf("Close failed: err=%v closed=%v", closeErr, fakeCl.closed)
		}
	})

	t.Run("broker_errors_and_client_closed", func(t *testing.T) {
		t.Parallel()

		for _, tc := range [...]struct {
			syncErr, flushErr error
			name              string
			wantFlushErr      bool
		}{
			{name: "client_closed", syncErr: kgo.ErrClientClosed, flushErr: kgo.ErrClientClosed, wantFlushErr: false},
			{name: "broker_failure", syncErr: errors.New("broker timeout"), flushErr: errors.New("flush timeout"), wantFlushErr: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				fakeCl := new(fakeProduceClient{syncErr: tc.syncErr, flushErr: tc.flushErr})
				p := newFranzProducerWithTestClient(fakeCl, synthTopicName, nil)
				if err := p.ProduceUsageEvent(t.Context(), ev); err == nil {
					t.Fatal("expected ProduceUsageEvent error, got nil")
				}
				flushErr := p.Flush(t.Context())
				if (flushErr != nil) != tc.wantFlushErr {
					t.Fatalf("Flush() err = %v, wantErr = %v", flushErr, tc.wantFlushErr)
				}
			})
		}
	})
}

func TestFranzDLQProducer_ProduceDLQ(t *testing.T) {
	t.Parallel()

	t.Run("produces_with_dlq_headers_and_truncates_error", func(t *testing.T) {
		t.Parallel()

		fakeCl := new(fakeProduceClient)
		dlq := new(FranzDLQProducer{client: fakeCl, topic: "lateledger.dlq"})

		srcRec := new(kgo.Record{
			Topic:     synthTopicName,
			Partition: 2,
			Offset:    77,
			Key:       []byte("k"),
			Value:     []byte("v"),
			Headers:   []kgo.RecordHeader{{Key: "orig", Value: []byte("1")}},
		})
		longCause := errors.New(strings.Repeat("x", dlqMaxErrorBytes+50))
		if err := dlq.ProduceDLQ(t.Context(), srcRec, longCause); err != nil {
			t.Fatalf("ProduceDLQ failed: %v", err)
		}
		if len(fakeCl.records) != 1 {
			t.Fatalf("expected 1 DLQ record, got %d", len(fakeCl.records))
		}
		carrier := (*RecordHeaderCarrier)(&fakeCl.records[0].Headers)
		if carrier.Get(dlqHeaderSourceTopic) != synthTopicName || carrier.Get(dlqHeaderSourcePartition) != "2" || carrier.Get(dlqHeaderSourceOffset) != "77" {
			t.Fatalf("unexpected DLQ metadata headers: %+v", fakeCl.records[0].Headers)
		}
		if len(carrier.Get(dlqHeaderError)) != dlqMaxErrorBytes {
			t.Fatalf("expected truncated DLQ error len %d, got %d", dlqMaxErrorBytes, len(carrier.Get(dlqHeaderError)))
		}
		if closeErr := dlq.Close(); closeErr != nil || !fakeCl.closed {
			t.Fatalf("Close failed: err=%v closed=%v", closeErr, fakeCl.closed)
		}
	})

	t.Run("broker_error_propagates", func(t *testing.T) {
		t.Parallel()

		fakeCl := new(fakeProduceClient{syncErr: errors.New("dlq write failed")})
		dlq := new(FranzDLQProducer{client: fakeCl, topic: "lateledger.dlq"})
		if err := dlq.ProduceDLQ(t.Context(), new(kgo.Record{Offset: 5}), errors.New("bad json")); err == nil {
			t.Fatal("expected ProduceDLQ error on broker failure, got nil")
		}
	})
}
