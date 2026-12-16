package grpcservice

import (
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
)

func BenchmarkIngest_ProtobufSerialization(b *testing.B) {
	req := new(ingestv1.IngestUsageRequest{
		TenantId:       uuid.New().String(),
		AccountId:      "acct-synth-bench-001",
		MeterId:        synthMeterID,
		DeltaMicro:     75000,
		IdempotencyKey: "idem-synth-bench-proto-001",
		EventTime:      timestamppb.New(synthEpoch),
	})

	b.ReportAllocs()
	for b.Loop() {
		encoded, err := proto.Marshal(req)
		if err != nil {
			b.Fatalf("marshal error: %v", err)
		}

		decoded := new(ingestv1.IngestUsageRequest)
		if unmarshalErr := proto.Unmarshal(encoded, decoded); unmarshalErr != nil {
			b.Fatalf("unmarshal error: %v", unmarshalErr)
		}
	}
}

func BenchmarkIngestHandler_IngestUsage_Unit(b *testing.B) {
	handler := NewIngestHandler(noopAdmitter{}, noopProducer{}, nil, nil, nil)
	now := time.Now().UTC()
	req := new(ingestv1.IngestUsageRequest{
		TenantId:       uuid.New().String(),
		AccountId:      "acct-synth-bench-002",
		MeterId:        synthMeterID,
		DeltaMicro:     1000,
		IdempotencyKey: "idem-synth-bench-unit-001",
		EventTime:      timestamppb.New(now.Add(-time.Minute)),
	})

	b.ReportAllocs()
	for b.Loop() {
		resp, err := handler.IngestUsage(b.Context(), req)
		if err != nil || !resp.GetAdmitted() {
			b.Fatalf("IngestUsage failed: resp=%+v, err=%v", resp, err)
		}
	}
}
