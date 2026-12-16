package kafka

import (
	"testing"
	"uuid"

	"github.com/flexer2006/lateledger/internal/domain"
)

func TestJSONCodec_EncodeDecode(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()

	tests := [...]struct {
		event *domain.UsageEvent
		name  string
	}{
		{
			name: "standard_accepted_event",
			event: new(domain.UsageEvent{
				TenantID:       tenantID,
				EventID:        "evt-synth-123",
				AccountID:      "acct-synth-001",
				MeterID:        "meter-synth-001",
				Amount:         1500000,
				IdempotencyKey: "idem-synth-001",
				EventTime:      synthEpoch,
				ArrivalTime:    synthEpoch,
				TargetWindowID: "win-synth-001",
				TraceContext:   synthTraceParentHex,
				Status:         domain.UsageEventStatusAccepted,
				Metadata:       `{"fixture_class":"class-01"}`,
				CreatedAt:      synthEpoch,
			}),
		},
		{
			name: "degraded_zero_amount_event",
			event: new(domain.UsageEvent{
				TenantID:       tenantID,
				EventID:        "evt-synth-456",
				AccountID:      "acct-synth-002",
				MeterID:        "meter-synth-002",
				Amount:         0,
				IdempotencyKey: "idem-synth-002",
				EventTime:      synthEpoch,
				ArrivalTime:    synthEpoch,
				Degraded:       true,
				Status:         domain.UsageEventStatusAccepted,
				CreatedAt:      synthEpoch,
			}),
		},
	}

	codec := NewJSONCodec()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			data, err := codec.Encode(tc.event)
			if err != nil {
				t.Fatalf("encode failed: %v", err)
			}
			if len(data) == 0 {
				t.Fatal("encoded data must not be empty")
			}

			decoded, err := codec.Decode(data)
			if err != nil {
				t.Fatalf("decode failed: %v", err)
			}

			if decoded.TenantID != tc.event.TenantID {
				t.Errorf("tenant ID mismatch: %v vs %v", decoded.TenantID, tc.event.TenantID)
			}
			if decoded.EventID != tc.event.EventID {
				t.Errorf("event ID mismatch: %s vs %s", decoded.EventID, tc.event.EventID)
			}
			if decoded.AccountID != tc.event.AccountID {
				t.Errorf("account ID mismatch: %s vs %s", decoded.AccountID, tc.event.AccountID)
			}
			if decoded.MeterID != tc.event.MeterID {
				t.Errorf("meter ID mismatch: %s vs %s", decoded.MeterID, tc.event.MeterID)
			}
			if decoded.Amount != tc.event.Amount {
				t.Errorf("amount mismatch: %d vs %d", decoded.Amount, tc.event.Amount)
			}
			if decoded.IdempotencyKey != tc.event.IdempotencyKey {
				t.Errorf("idempotency key mismatch: %s vs %s", decoded.IdempotencyKey, tc.event.IdempotencyKey)
			}
			if decoded.TraceContext != tc.event.TraceContext {
				t.Errorf("trace context mismatch: %s vs %s", decoded.TraceContext, tc.event.TraceContext)
			}
			if decoded.Status != tc.event.Status {
				t.Errorf("status mismatch: %s vs %s", decoded.Status, tc.event.Status)
			}
			if decoded.Metadata != tc.event.Metadata {
				t.Errorf("metadata mismatch: %s vs %s", decoded.Metadata, tc.event.Metadata)
			}
			if decoded.Degraded != tc.event.Degraded {
				t.Errorf("degraded mismatch: %v vs %v", decoded.Degraded, tc.event.Degraded)
			}
		})
	}
}

func TestJSONCodec_Errors(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name  string
		event *domain.UsageEvent
		data  []byte
		isEnc bool
	}{
		{
			name:  "encode_nil_event",
			isEnc: true,
		},
		{
			name: "decode_nil_data",
			data: nil,
		},
		{
			name: "decode_empty_slice",
			data: []byte{},
		},
		{
			name: "decode_invalid_json",
			data: []byte("not-json"),
		},
	}

	codec := NewJSONCodec()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if tc.isEnc {
				if _, err := codec.Encode(tc.event); err == nil {
					t.Fatal("expected error encoding nil event, got nil")
				}
				return
			}
			if _, err := codec.Decode(tc.data); err == nil {
				t.Fatalf("expected error decoding %q, got nil", tc.data)
			}
		})
	}
}
