package kafka

import (
	"context"
	"fmt"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/flexer2006/lateledger/internal/domain"
)

func BenchmarkJSONCodec_EncodeDecode(b *testing.B) {
	codec := NewJSONCodec()
	event := new(domain.UsageEvent{
		TenantID:       uuid.New(),
		EventID:        "evt-synth-bench-001",
		AccountID:      "acct-synth-bench-001",
		MeterID:        synthMeterID,
		Amount:         1500000,
		IdempotencyKey: "idem-synth-bench-001",
		EventTime:      synthEpoch,
		ArrivalTime:    synthEpoch,
		TargetWindowID: synthWindowBenchID,
		TraceContext:   synthTraceParentHex,
		Status:         domain.UsageEventStatusAccepted,
		Metadata:       `{"fixture_class":"class-01"}`,
		CreatedAt:      synthEpoch,
	})

	b.ReportAllocs()
	for b.Loop() {
		data, err := codec.Encode(event)
		if err != nil {
			b.Fatalf("encode failed: %v", err)
		}
		decoded, err := codec.Decode(data)
		if err != nil {
			b.Fatalf("decode failed: %v", err)
		}
		if decoded.EventID != event.EventID {
			b.Fatalf("event ID mismatch: %s vs %s", decoded.EventID, event.EventID)
		}
	}
}

func BenchmarkBatchConsumerInbox_Unit(b *testing.B) {
	const (
		batchSize       = 10
		benchGroup      = "group-synth-bench"
		benchTopic      = "topic-synth-bench"
		benchAccountID  = "acct-synth-bench-001"
		benchEventUnits = 100
	)

	codec := NewJSONCodec()
	repo := new(benchInboxRepo)
	proc := NewBatchProcessor(repo, codec, benchGroup, benchTopic)
	proc.SetPartitionFencingToken(0, 1)

	tx := new(stubTx{defaultRow: staticBenchRow})
	proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
		return tx, nil
	})

	tenantID := uuid.New()
	records := make([]*kgo.Record, batchSize)
	for j := range batchSize {
		event := new(domain.UsageEvent{
			TenantID:       tenantID,
			EventID:        fmt.Sprintf("evt-synth-bench-%d", j),
			AccountID:      benchAccountID,
			MeterID:        synthMeterID,
			Amount:         benchEventUnits,
			IdempotencyKey: fmt.Sprintf("idem-synth-bench-%d", j),
			EventTime:      synthEpoch,
			ArrivalTime:    synthEpoch,
			TargetWindowID: synthWindowBenchID,
			Status:         domain.UsageEventStatusAccepted,
			CreatedAt:      synthEpoch,
		})
		payload, err := codec.Encode(event)
		if err != nil {
			b.Fatalf("encode failed: %v", err)
		}
		records[j] = new(kgo.Record{
			Key:       []byte(event.AccountID),
			Value:     payload,
			Topic:     benchTopic,
			Partition: 0,
			Offset:    int64(j),
		})
	}

	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if err := proc.ProcessPartitionBatch(ctx, 0, records); err != nil {
			b.Fatalf("ProcessPartitionBatch failed: %v", err)
		}
	}
}
