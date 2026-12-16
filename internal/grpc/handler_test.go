package grpcservice

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

func assertStatusCode(t *testing.T, err error, expected codes.Code) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error code %v, got nil", expected)
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got: %v", err)
	}
	if st.Code() != expected {
		t.Fatalf("status code mismatch: expected %v, got %v (msg: %s)", expected, st.Code(), st.Message())
	}
}

func TestIngestHandler_IngestUsage_Validation(t *testing.T) {
	t.Parallel()

	validTenant := uuid.New().String()
	now := timestamppb.Now()

	tests := [...]struct {
		req             *ingestv1.IngestUsageRequest
		name, forbidSub string
	}{
		{
			name: "nil_request",
			req:  nil,
		},
		{
			name: "invalid_uuid_sanitized",
			req: new(ingestv1.IngestUsageRequest{
				TenantId:       "invalid-tenant-tok-001",
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     100,
				IdempotencyKey: "idem-synth-001",
				EventTime:      now,
			}),
			forbidSub: "invalid-tenant-tok-001",
		},
		{
			name: "nil_uuid",
			req: new(ingestv1.IngestUsageRequest{
				TenantId:       uuid.Nil().String(),
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     100,
				IdempotencyKey: "idem-synth-001",
				EventTime:      now,
			}),
		},
		{
			name: "empty_account_id",
			req: new(ingestv1.IngestUsageRequest{
				TenantId:       validTenant,
				AccountId:      "",
				MeterId:        synthMeterID,
				DeltaMicro:     100,
				IdempotencyKey: "idem-synth-001",
				EventTime:      now,
			}),
		},
		{
			name: "whitespace_account_id",
			req: new(ingestv1.IngestUsageRequest{
				TenantId:       validTenant,
				AccountId:      "   ",
				MeterId:        synthMeterID,
				DeltaMicro:     100,
				IdempotencyKey: "idem-synth-001",
				EventTime:      now,
			}),
		},
		{
			name: "delimiter_injection_account_id",
			req: new(ingestv1.IngestUsageRequest{
				TenantId:       validTenant,
				AccountId:      "acct:injection{1}",
				MeterId:        synthMeterID,
				DeltaMicro:     100,
				IdempotencyKey: "idem-synth-001",
				EventTime:      now,
			}),
		},
		{
			name: "empty_meter_id",
			req: new(ingestv1.IngestUsageRequest{
				TenantId:       validTenant,
				AccountId:      synthAccountID,
				MeterId:        "",
				DeltaMicro:     100,
				IdempotencyKey: "idem-synth-001",
				EventTime:      now,
			}),
		},
		{
			name: "whitespace_meter_id",
			req: new(ingestv1.IngestUsageRequest{
				TenantId:       validTenant,
				AccountId:      synthAccountID,
				MeterId:        " \t ",
				DeltaMicro:     100,
				IdempotencyKey: "idem-synth-001",
				EventTime:      now,
			}),
		},
		{
			name: "zero_delta",
			req: new(ingestv1.IngestUsageRequest{
				TenantId:       validTenant,
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     0,
				IdempotencyKey: "idem-synth-001",
				EventTime:      now,
			}),
		},
		{
			name: "negative_delta",
			req: new(ingestv1.IngestUsageRequest{
				TenantId:       validTenant,
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     -100,
				IdempotencyKey: "idem-synth-001",
				EventTime:      now,
			}),
		},
		{
			name: "empty_idempotency_key",
			req: new(ingestv1.IngestUsageRequest{
				TenantId:       validTenant,
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     100,
				IdempotencyKey: "",
				EventTime:      now,
			}),
		},
		{
			name: "whitespace_idempotency_key",
			req: new(ingestv1.IngestUsageRequest{
				TenantId:       validTenant,
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     100,
				IdempotencyKey: "   ",
				EventTime:      now,
			}),
		},
		{
			name: "overlong_idempotency_key",
			req: new(ingestv1.IngestUsageRequest{
				TenantId:       validTenant,
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     100,
				IdempotencyKey: strings.Repeat("x", domain.MaxIdempotencyKeyLength+1),
				EventTime:      now,
			}),
		},
		{
			name: "nil_event_time",
			req: new(ingestv1.IngestUsageRequest{
				TenantId:       validTenant,
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     100,
				IdempotencyKey: "idem-synth-valid",
				EventTime:      nil,
			}),
		},
		{
			name: "invalid_event_time_nanos",
			req: new(ingestv1.IngestUsageRequest{
				TenantId:       validTenant,
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     100,
				IdempotencyKey: "idem-synth-bad-nanos",
				EventTime:      new(timestamppb.Timestamp{Seconds: now.GetSeconds(), Nanos: -1}),
			}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := NewIngestHandler(new(fakeAdmission), new(fakeProducer), nil, nil, nil)
			_, err := handler.IngestUsage(t.Context(), tt.req)
			assertStatusCode(t, err, codes.InvalidArgument)
			if tt.forbidSub != "" && strings.Contains(err.Error(), tt.forbidSub) {
				t.Fatalf("expected sanitized error without %q, got: %v", tt.forbidSub, err)
			}
		})
	}
}

func TestIngestHandler_IngestUsage_ClockSkew(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	tests := [...]struct {
		eventTime     time.Time
		name, idemKey string
	}{
		{
			name:      "future_beyond_5s",
			eventTime: now.Add(10 * time.Second),
			idemKey:   "idem-synth-future",
		},
		{
			name:      "historical_beyond_30d",
			eventTime: now.Add(-35 * 24 * time.Hour),
			idemKey:   "idem-synth-stale",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			handler := NewIngestHandler(new(fakeAdmission), new(fakeProducer), nil, nil, nil)
			req := new(ingestv1.IngestUsageRequest{
				TenantId:       uuid.New().String(),
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     100,
				IdempotencyKey: tt.idemKey,
				EventTime:      timestamppb.New(tt.eventTime),
			})
			_, err := handler.IngestUsage(t.Context(), req)
			assertStatusCode(t, err, codes.InvalidArgument)
		})
	}
}

func TestIngestHandler_IngestUsage_Outcomes(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		admitFn                                   func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error)
		produceFn                                 func(context.Context, *domain.UsageEvent) error
		name                                      string
		wantProduced                              int
		wantRefundCalls, wantRemaining, wantEpoch int64
		wantCode                                  codes.Code
		wantAdmitted                              bool
	}{
		{
			name: "quota_exceeded",
			admitFn: func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error) {
				return new(domain.AdmissionResult{
					Admitted:     false,
					Remaining:    0,
					Reason:       domain.ReasonQuotaExceeded,
					CurrentEpoch: 1,
				}), nil
			},
			wantCode:     codes.ResourceExhausted,
			wantProduced: 0,
		},
		{
			name: "kafka_produce_failure_honest_ack",
			produceFn: func(context.Context, *domain.UsageEvent) error {
				return errors.New("kafka cluster unreachable")
			},
			wantCode:        codes.Unavailable,
			wantProduced:    0,
			wantRefundCalls: 1,
		},
		{
			name: "admitted_success",
			admitFn: func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error) {
				return new(domain.AdmissionResult{
					Admitted:     true,
					Remaining:    450000,
					CurrentEpoch: 3,
				}), nil
			},
			wantCode:      codes.OK,
			wantProduced:  1,
			wantAdmitted:  true,
			wantRemaining: 450000,
			wantEpoch:     3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reg := prometheus.NewRegistry()
			m := telemetry.NewMetrics(reg)
			adm := new(fakeAdmission{admitFn: tt.admitFn})
			prod := new(fakeProducer{produceFn: tt.produceFn})
			handler := NewIngestHandler(adm, prod, nil, nil, nil)
			handler.SetMetrics(m)

			tenantID := uuid.New().String()
			req := new(ingestv1.IngestUsageRequest{
				TenantId:       tenantID,
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     50000,
				IdempotencyKey: "idem-synth-" + tt.name,
				EventTime:      timestamppb.Now(),
				Dimensions:     map[string]string{"region": "us-east"},
			})

			resp, err := handler.IngestUsage(t.Context(), req)
			if tt.wantCode != codes.OK {
				assertStatusCode(t, err, tt.wantCode)
				if got := len(prod.events()); got != tt.wantProduced {
					t.Fatalf("expected %d produced events, got %d", tt.wantProduced, got)
				}
				if got := adm.refundCalls.Load(); got != tt.wantRefundCalls {
					t.Fatalf("expected %d refund calls, got %d", tt.wantRefundCalls, got)
				}
				families, gErr := reg.Gather()
				if gErr != nil {
					t.Fatalf("gather metrics: %v", gErr)
				}
				for _, fam := range families {
					if fam.GetName() == "lateledger_ingest_admitted_events_total" {
						for _, metric := range fam.GetMetric() {
							if metric.GetCounter().GetValue() != 0 {
								t.Fatalf("expected admitted_events_total == 0 on failed produce, got %v", metric.GetCounter().GetValue())
							}
						}
					}
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if resp.Status != ingestv1.IngestStatus_INGEST_STATUS_ADMITTED || resp.Admitted != tt.wantAdmitted {
				t.Fatalf("unexpected status/admitted: status=%v admitted=%v", resp.Status, resp.Admitted)
			}
			if resp.RemainingQuota != tt.wantRemaining {
				t.Errorf("remaining quota mismatch: got %d, want %d", resp.RemainingQuota, tt.wantRemaining)
			}
			if resp.CurrentEpoch != tt.wantEpoch {
				t.Errorf("current epoch mismatch: got %d, want %d", resp.CurrentEpoch, tt.wantEpoch)
			}
			if resp.TransactionId == "" {
				t.Error("transaction ID must not be empty")
			}

			events := prod.events()
			if len(events) != tt.wantProduced {
				t.Fatalf("expected %d produced event, got %d", tt.wantProduced, len(events))
			}
			if events[0].TenantID.String() != tenantID {
				t.Errorf("event tenant mismatch: %s vs %s", events[0].TenantID, tenantID)
			}
			if events[0].Amount != 50000 {
				t.Errorf("event amount mismatch: %d vs 50000", events[0].Amount)
			}
			if events[0].IdempotencyKey != req.IdempotencyKey {
				t.Errorf("event idempotency key mismatch: %s", events[0].IdempotencyKey)
			}
			var decodedMeta map[string]string
			if mErr := jsonv2.Unmarshal([]byte(events[0].Metadata), &decodedMeta); mErr != nil || decodedMeta["region"] != "us-east" {
				t.Fatalf("expected dimensions wired into UsageEvent.Metadata, got %q (err=%v)", events[0].Metadata, mErr)
			}
		})
	}
}

func TestIngestHandler_TargetWindowIDResolution(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		repo               ActiveWindowReader
		name, wantWindowID string
	}{
		{
			name: "open_window_assigned",
			repo: new(stubWindowReader{
				windowID:     synthWindowID,
				windowStatus: domain.WindowStateOpen,
			}),
			wantWindowID: synthWindowID,
		},
		{
			name: "closed_window_excluded",
			repo: new(stubWindowReader{
				windowID:     "win-synth-closed-001",
				windowStatus: domain.WindowStateClosed,
			}),
			wantWindowID: "",
		},
		{
			name: "archived_window_excluded",
			repo: new(stubWindowReader{
				windowID:     "win-synth-archived-001",
				windowStatus: domain.WindowStateArchived,
			}),
			wantWindowID: "",
		},
		{
			name:         "nil_repo_empty_window",
			repo:         nil,
			wantWindowID: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prod := new(fakeProducer)
			handler := NewIngestHandler(new(fakeAdmission), prod, tt.repo, nil, nil)

			resp, err := handler.IngestUsage(t.Context(), new(ingestv1.IngestUsageRequest{
				TenantId:       uuid.New().String(),
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     100,
				IdempotencyKey: "idem-synth-win-" + tt.name,
				EventTime:      timestamppb.Now(),
			}))
			if err != nil || !resp.GetAdmitted() {
				t.Fatalf("IngestUsage failed: resp=%v err=%v", resp, err)
			}

			events := prod.events()
			if len(events) != 1 || events[0].TargetWindowID != tt.wantWindowID {
				t.Fatalf("expected TargetWindowID %q, got %+v", tt.wantWindowID, events)
			}
		})
	}
}

func TestIngestHandler_IngestStream_BatchAndDuplicates(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New().String()
	now := timestamppb.Now()
	overlongKey := strings.Repeat("x", domain.MaxIdempotencyKeyLength+1)
	badNanosTS := new(timestamppb.Timestamp{Seconds: now.GetSeconds(), Nanos: 1_000_000_000})

	tests := [...]struct {
		admitFn                                               func(*atomic.Int32) func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error)
		buildRequests                                         func() []*ingestv1.IngestStreamRequest
		name                                                  string
		wantBatchID                                           string
		wantItemStatus                                        []ingestv1.IngestStatus
		wantTotal, wantAdmitted, wantRejected, wantSuppressed int64
		wantProduced                                          int
		wantOverallStatus                                     ingestv1.IngestStatus
		wantAdmitCalls                                        int32
	}{
		{
			name: "mixed_batch_admitted_and_rejected",
			admitFn: func(calls *atomic.Int32) func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error) {
				return func(_ context.Context, _ uuid.UUID, accountID, _ string, _ int64) (*domain.AdmissionResult, error) {
					calls.Add(1)
					if accountID == "acct-synth-overquota" {
						return new(domain.AdmissionResult{Admitted: false, Reason: domain.ReasonQuotaExceeded}), nil
					}
					return new(domain.AdmissionResult{Admitted: true, Remaining: 50000}), nil
				}
			},
			buildRequests: func() []*ingestv1.IngestStreamRequest {
				return []*ingestv1.IngestStreamRequest{
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: "acct-synth-001", MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: "idem-synth-stream-1", EventTime: now, BatchId: "batch-synth-001", Dimensions: map[string]string{"tier": "pro"}}),
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: "acct-synth-002", MeterId: synthMeterID, DeltaMicro: 200, IdempotencyKey: "idem-synth-stream-2", EventTime: now}),
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: "acct-synth-overquota", MeterId: synthMeterID, DeltaMicro: 300, IdempotencyKey: "idem-synth-stream-3", EventTime: now}),
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: "acct-synth-001", MeterId: synthMeterID, DeltaMicro: -50, IdempotencyKey: "idem-synth-stream-4", EventTime: now}),
				}
			},
			wantTotal:         4,
			wantAdmitted:      2,
			wantRejected:      2,
			wantSuppressed:    0,
			wantProduced:      2,
			wantAdmitCalls:    3,
			wantBatchID:       "batch-synth-001",
			wantOverallStatus: ingestv1.IngestStatus_INGEST_STATUS_ADMITTED,
		},
		{
			name: "in_batch_duplicate_suppression",
			buildRequests: func() []*ingestv1.IngestStreamRequest {
				return []*ingestv1.IngestStreamRequest{
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: "idem-synth-A", EventTime: now}),
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: "idem-synth-B", EventTime: now}),
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: "idem-synth-A", EventTime: now}),
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: "idem-synth-B", EventTime: now}),
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: "idem-synth-C", EventTime: now}),
				}
			},
			wantTotal:         5,
			wantAdmitted:      3,
			wantRejected:      0,
			wantSuppressed:    2,
			wantProduced:      3,
			wantAdmitCalls:    3,
			wantOverallStatus: ingestv1.IngestStatus_INGEST_STATUS_ADMITTED,
		},
		{
			name: "in_batch_conflict_same_idem_different_params",
			buildRequests: func() []*ingestv1.IngestStreamRequest {
				return []*ingestv1.IngestStreamRequest{
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: "idem-synth-conflict", EventTime: now}),
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 999, IdempotencyKey: "idem-synth-conflict", EventTime: now}),
				}
			},
			wantTotal:         2,
			wantAdmitted:      1,
			wantRejected:      1,
			wantSuppressed:    0,
			wantProduced:      1,
			wantAdmitCalls:    1,
			wantOverallStatus: ingestv1.IngestStatus_INGEST_STATUS_ADMITTED,
			wantItemStatus: []ingestv1.IngestStatus{
				ingestv1.IngestStatus_INGEST_STATUS_ADMITTED,
				ingestv1.IngestStatus_INGEST_STATUS_REJECTED_DUPLICATE_CONFLICT,
			},
		},
		{
			name: "all_invalid_argument_sets_exact_overall_status",
			buildRequests: func() []*ingestv1.IngestStreamRequest {
				return []*ingestv1.IngestStreamRequest{
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: "   ", MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: "idem-1", EventTime: now}),
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 0, IdempotencyKey: "idem-2", EventTime: now}),
				}
			},
			wantTotal:         2,
			wantAdmitted:      0,
			wantRejected:      2,
			wantSuppressed:    0,
			wantProduced:      0,
			wantAdmitCalls:    0,
			wantOverallStatus: ingestv1.IngestStatus_INGEST_STATUS_REJECTED_INVALID_ARGUMENT,
		},
		{
			name: "mixed_invalid_and_clock_skew_sets_unspecified_overall_status",
			buildRequests: func() []*ingestv1.IngestStreamRequest {
				return []*ingestv1.IngestStreamRequest{
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 0, IdempotencyKey: "idem-bad", EventTime: now}),
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: "idem-skew", EventTime: timestamppb.New(now.AsTime().Add(time.Minute))}),
				}
			},
			wantTotal:         2,
			wantAdmitted:      0,
			wantRejected:      2,
			wantSuppressed:    0,
			wantProduced:      0,
			wantAdmitCalls:    0,
			wantOverallStatus: ingestv1.IngestStatus_INGEST_STATUS_UNSPECIFIED,
		},
		{
			name: "invalid_idempotency_keys_and_bad_timestamp_rejected",
			buildRequests: func() []*ingestv1.IngestStreamRequest {
				return []*ingestv1.IngestStreamRequest{
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: "", EventTime: now}),
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: overlongKey, EventTime: now}),
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: "idem-synth-bad-ts", EventTime: badNanosTS}),
					new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: "idem-synth-valid-128", EventTime: now}),
				}
			},
			wantTotal:         4,
			wantAdmitted:      1,
			wantRejected:      3,
			wantSuppressed:    0,
			wantProduced:      1,
			wantAdmitCalls:    1,
			wantOverallStatus: ingestv1.IngestStatus_INGEST_STATUS_ADMITTED,
			wantItemStatus: []ingestv1.IngestStatus{
				ingestv1.IngestStatus_INGEST_STATUS_REJECTED_INVALID_ARGUMENT,
				ingestv1.IngestStatus_INGEST_STATUS_REJECTED_INVALID_ARGUMENT,
				ingestv1.IngestStatus_INGEST_STATUS_REJECTED_INVALID_ARGUMENT,
				ingestv1.IngestStatus_INGEST_STATUS_ADMITTED,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var admitCalls atomic.Int32
			admitFn := func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error) {
				admitCalls.Add(1)
				return new(domain.AdmissionResult{Admitted: true, Remaining: 50000}), nil
			}
			if tt.admitFn != nil {
				admitFn = tt.admitFn(&admitCalls)
			}

			adm := new(fakeAdmission{admitFn: admitFn})
			prod := new(fakeProducer)
			handler := NewIngestHandler(adm, prod, nil, nil, nil)
			stream := newFakeIngestStream(t, tt.buildRequests(), nil)

			if err := handler.IngestStream(stream); err != nil {
				t.Fatalf("unexpected stream error: %v", err)
			}

			resp := stream.response
			if resp == nil {
				t.Fatal("expected stream response, got nil")
			}
			if resp.TotalReceived != tt.wantTotal {
				t.Errorf("total received mismatch: %d vs %d", resp.TotalReceived, tt.wantTotal)
			}
			if resp.AdmittedCount != tt.wantAdmitted {
				t.Errorf("admitted count mismatch: %d vs %d", resp.AdmittedCount, tt.wantAdmitted)
			}
			if resp.RejectedCount != tt.wantRejected {
				t.Errorf("rejected count mismatch: %d vs %d", resp.RejectedCount, tt.wantRejected)
			}
			if resp.SuppressedCount != tt.wantSuppressed {
				t.Errorf("suppressed count mismatch: %d vs %d", resp.SuppressedCount, tt.wantSuppressed)
			}
			if resp.OverallStatus != tt.wantOverallStatus {
				t.Errorf("overall status mismatch: %v vs %v", resp.OverallStatus, tt.wantOverallStatus)
			}
			if tt.wantBatchID != "" && resp.BatchId != tt.wantBatchID {
				t.Errorf("batch_id mismatch: %q vs %q", resp.BatchId, tt.wantBatchID)
			}
			if got := len(prod.events()); got != tt.wantProduced {
				t.Fatalf("expected %d produced events, got %d", tt.wantProduced, got)
			}
			if got := admitCalls.Load(); got != tt.wantAdmitCalls {
				t.Fatalf("expected %d admit calls, got %d", tt.wantAdmitCalls, got)
			}
			for i, wantSt := range tt.wantItemStatus {
				if resp.ItemResults[i].Status != wantSt {
					t.Errorf("item %d status mismatch: got %v, want %v", i, resp.ItemResults[i].Status, wantSt)
				}
			}
		})
	}
}

func TestIngestHandler_IngestStream_MidStreamNotFoundPreservesPriorCommits(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New().String()
	now := timestamppb.Now()
	adm := new(fakeAdmission{
		admitFn: func(_ context.Context, _ uuid.UUID, accountID, _ string, _ int64) (*domain.AdmissionResult, error) {
			if accountID == "acct-missing" {
				return nil, domain.NewError(domain.CodeNotFound, errMsgAccountMeterNotFound)
			}
			return new(domain.AdmissionResult{Admitted: true, Remaining: 1000, CurrentEpoch: 2}), nil
		},
	})
	prod := new(fakeProducer)
	handler := NewIngestHandler(adm, prod, nil, nil, nil)
	stream := newFakeIngestStream(t, []*ingestv1.IngestStreamRequest{
		new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: synthAccountID, MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: "idem-ok-1", EventTime: now}),
		new(ingestv1.IngestStreamRequest{TenantId: tenantID, AccountId: "acct-missing", MeterId: synthMeterID, DeltaMicro: 100, IdempotencyKey: "idem-missing-2", EventTime: now}),
	}, nil)

	if err := handler.IngestStream(stream); err != nil {
		t.Fatalf("expected SendAndClose on mid-stream NotFound after admitted item, got %v", err)
	}
	if stream.response == nil || stream.response.AdmittedCount != 1 || stream.response.RejectedCount != 1 {
		t.Fatalf("unexpected partial stream response: %+v", stream.response)
	}
	if stream.response.ItemResults[1].Status != ingestv1.IngestStatus_INGEST_STATUS_REJECTED_NOT_FOUND {
		t.Fatalf("expected REJECTED_NOT_FOUND on item 1, got %v", stream.response.ItemResults[1].Status)
	}
}

func TestIngestHandler_IngestStream_ErrorsAndBatchLimits(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New().String()
	now := timestamppb.Now()

	makeRequests := func(count int) []*ingestv1.IngestStreamRequest {
		reqs := make([]*ingestv1.IngestStreamRequest, count)
		for i := range reqs {
			reqs[i] = new(ingestv1.IngestStreamRequest{
				TenantId:       tenantID,
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     10,
				IdempotencyKey: fmt.Sprintf("idem-synth-k-%d", i),
				EventTime:      now,
			})
		}
		return reqs
	}

	tests := [...]struct {
		recvErr         error
		name, forbidSub string
		admitFn         func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error)
		produceFn       func(context.Context, *domain.UsageEvent) error
		requests        []*ingestv1.IngestStreamRequest
		maxBatch        int
		wantRefunded    int64
		wantCode        codes.Code
	}{
		{
			name:     "default_max_batch_exceeded",
			requests: makeRequests(DefaultMaxStreamBatchSize + 1),
			wantCode: codes.ResourceExhausted,
		},
		{
			name:     "configured_max_batch_exceeded",
			maxBatch: 2,
			requests: makeRequests(3),
			wantCode: codes.ResourceExhausted,
		},
		{
			name:     "dual_outage_unavailable_sanitized",
			requests: makeRequests(1),
			admitFn: func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error) {
				return nil, errors.New("postgres://role-synth:tok-redact-001@db.invalid:5432 connection refused")
			},
			wantCode:  codes.Unavailable,
			forbidSub: "tok-redact-001",
		},
		{
			name:     "missing_account_not_found",
			requests: makeRequests(1),
			admitFn: func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error) {
				return nil, domain.NewError(domain.CodeNotFound, errMsgAccountMeterNotFound)
			},
			wantCode: codes.NotFound,
		},
		{
			name:      "stream_recv_deadline_exceeded_sanitized",
			recvErr:   status.Error(codes.DeadlineExceeded, "internal tcp socket detail 192.0.2.99"),
			wantCode:  codes.DeadlineExceeded,
			forbidSub: "192.0.2.99",
		},
		{
			name:     "kafka_produce_failure_refunds_quota",
			requests: makeRequests(1),
			produceFn: func(context.Context, *domain.UsageEvent) error {
				return errors.New("broker down")
			},
			wantCode:     codes.Unavailable,
			wantRefunded: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			adm := new(fakeAdmission{admitFn: tt.admitFn})
			prod := new(fakeProducer{produceFn: tt.produceFn})
			handler := NewIngestHandler(adm, prod, nil, nil, nil)
			if tt.maxBatch > 0 {
				handler.SetMaxStreamBatch(tt.maxBatch)
			}

			stream := newFakeIngestStream(t, tt.requests, tt.recvErr)
			err := handler.IngestStream(stream)
			assertStatusCode(t, err, tt.wantCode)

			if tt.forbidSub != "" && strings.Contains(err.Error(), tt.forbidSub) {
				t.Fatalf("internal error detail %q leaked to client: %v", tt.forbidSub, err)
			}
			if stream.response != nil {
				t.Fatalf("expected nil SendAndClose response when failing closed, got %+v", stream.response)
			}
			if adm.refundCalls.Load() != tt.wantRefunded {
				t.Fatalf("expected %d refund calls, got %d", tt.wantRefunded, adm.refundCalls.Load())
			}
		})
	}
}

func TestIngestHandler_IdempotencyCoordinator_UnifiedAcrossUnaryAndStream(t *testing.T) {
	t.Parallel()

	tenantID := uuid.NewV7()
	now := timestamppb.Now()
	idem := newFakeIdempotencyCoordinator()
	var admitCalls atomic.Int32
	adm := new(fakeAdmission{
		admitFn: func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error) {
			admitCalls.Add(1)
			return new(domain.AdmissionResult{
				Admitted:     true,
				EventID:      "evt-synth-001",
				Remaining:    777,
				CurrentEpoch: 5,
			}), nil
		},
	})
	prod := new(fakeProducer)
	handler := NewIngestHandler(adm, prod, nil, idem, nil)

	resp1, err := handler.IngestUsage(t.Context(), new(ingestv1.IngestUsageRequest{
		TenantId:       tenantID.String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		DeltaMicro:     100,
		IdempotencyKey: "idem-unified-001",
		EventTime:      now,
	}))
	if err != nil || !resp1.GetAdmitted() {
		t.Fatalf("first IngestUsage failed: resp=%v err=%v", resp1, err)
	}

	resp2, err := handler.IngestUsage(t.Context(), new(ingestv1.IngestUsageRequest{
		TenantId:       tenantID.String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		DeltaMicro:     100,
		IdempotencyKey: "idem-unified-001",
		EventTime:      now,
	}))
	if err != nil {
		t.Fatalf("replay IngestUsage failed: %v", err)
	}
	if resp2.GetTransactionId() != resp1.GetTransactionId() || resp2.GetRemainingQuota() != 777 || resp2.GetCurrentEpoch() != 5 {
		t.Fatalf("replay response did not propagate deterministic fields: %+v vs %+v", resp2, resp1)
	}

	if _, cErr := handler.IngestUsage(t.Context(), new(ingestv1.IngestUsageRequest{
		TenantId:       tenantID.String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		DeltaMicro:     250,
		IdempotencyKey: "idem-unified-001",
		EventTime:      now,
	})); status.Code(cErr) != codes.AlreadyExists {
		t.Fatalf("expected AlreadyExists on mismatched payload, got %v", cErr)
	}

	stream := newFakeIngestStream(t, []*ingestv1.IngestStreamRequest{
		new(ingestv1.IngestStreamRequest{
			TenantId:       tenantID.String(),
			AccountId:      synthAccountID,
			MeterId:        synthMeterID,
			DeltaMicro:     100,
			IdempotencyKey: "idem-unified-001",
			EventTime:      now,
		}),
	}, nil)
	if sErr := handler.IngestStream(stream); sErr != nil {
		t.Fatalf("replay stream failed: %v", sErr)
	}
	if stream.response.GetSuppressedCount() != 1 || stream.response.GetAdmittedCount() != 0 {
		t.Fatalf("expected stream replay suppressed=1 admitted=0, got %+v", stream.response)
	}
	if admitCalls.Load() != 1 {
		t.Fatalf("expected AdmitEvent called exactly once, got %d", admitCalls.Load())
	}

	idem.mu.Lock()
	idem.records[fakeIdempotencyKey{tenantID: tenantID, idemKey: "idem-orphaned-wal"}] = IdempotencyRecord{
		State:        idempotencyStateFinalized,
		Fingerprint:  domain.RequestFingerprint(synthAccountID, synthMeterID, 100),
		EventID:      "evt-orphan-001",
		Remaining:    555,
		Epoch:        2,
		WALPersisted: false,
	}
	idem.mu.Unlock()

	orphanResp, err := handler.IngestUsage(t.Context(), new(ingestv1.IngestUsageRequest{
		TenantId:       tenantID.String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		DeltaMicro:     100,
		IdempotencyKey: "idem-orphaned-wal",
		EventTime:      now,
	}))
	if err != nil || orphanResp.GetTransactionId() != "evt-orphan-001" {
		t.Fatalf("orphaned WAL replay failed: resp=%+v err=%v", orphanResp, err)
	}
	if len(prod.events()) != 2 || prod.events()[1].EventID != "evt-orphan-001" {
		t.Fatalf("expected orphaned WAL event re-produced to Kafka, got %+v", prod.events())
	}
}

func TestIngestHandler_ConcurrentBurst_IdempotencyReplay(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var admitCount atomic.Int64
		leaderEntered := make(chan struct{})
		releaseAdmit := make(chan struct{})

		adm := new(fakeAdmission{
			admitFn: func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error) {
				admitCount.Add(1)
				close(leaderEntered)
				<-releaseAdmit
				return new(domain.AdmissionResult{
					Admitted:     true,
					Remaining:    500000,
					CurrentEpoch: 1,
				}), nil
			},
		})

		prod := new(fakeProducer)
		handler := NewIngestHandler(adm, prod, nil, nil, nil)

		tenantID := uuid.New().String()
		eventTime := timestamppb.Now()
		idemKey := "idem-synth-burst-001"

		type callResult struct {
			err  error
			resp *ingestv1.IngestUsageResponse
		}

		const concurrency = 50
		results := make([]callResult, concurrency)
		var wg sync.WaitGroup

		for idx := range concurrency {
			wg.Go(func() {
				req := new(ingestv1.IngestUsageRequest{
					TenantId:       tenantID,
					AccountId:      "acct-synth-burst",
					MeterId:        synthMeterID,
					DeltaMicro:     100,
					IdempotencyKey: idemKey,
					EventTime:      eventTime,
				})
				resp, err := handler.IngestUsage(t.Context(), req)
				results[idx] = callResult{resp: resp, err: err}
			})
		}

		<-leaderEntered
		synctest.Wait()
		close(releaseAdmit)
		wg.Wait()

		if count := admitCount.Load(); count != 1 {
			t.Fatalf("expected admitCount == 1, got %d", count)
		}
		if len(prod.events()) != 1 {
			t.Fatalf("expected 1 produced event, got %d", len(prod.events()))
		}

		var expectedTxID string
		for i, res := range results {
			if res.err != nil || res.resp == nil || !res.resp.Admitted || res.resp.TransactionId == "" {
				t.Fatalf("caller %d failed: resp=%+v err=%v", i, res.resp, res.err)
			}
			if i == 0 {
				expectedTxID = res.resp.TransactionId
			} else if res.resp.TransactionId != expectedTxID {
				t.Fatalf("caller %d divergent TransactionId: %s vs %s", i, res.resp.TransactionId, expectedTxID)
			}
		}
	})
}

func TestIngestHandler_ConcurrentBurst_ContextCancellationSafety(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var admitCount atomic.Int64
		leaderInAdmit := make(chan struct{})
		waiterAtSingleflight := make(chan struct{})
		releaseAdmit := make(chan struct{})

		adm := new(fakeAdmission{
			admitFn: func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error) {
				admitCount.Add(1)
				close(leaderInAdmit)
				<-releaseAdmit
				return new(domain.AdmissionResult{
					Admitted:     true,
					Remaining:    400000,
					CurrentEpoch: 1,
				}), nil
			},
		})

		prod := new(fakeProducer)
		handler := NewIngestHandler(adm, prod, nil, nil, nil)

		var callsBeforeSF atomic.Int64
		handler.beforeSingleflight = func() {
			if callsBeforeSF.Add(1) == 2 {
				close(waiterAtSingleflight)
			}
		}

		req := new(ingestv1.IngestUsageRequest{
			TenantId:       uuid.New().String(),
			AccountId:      "acct-synth-cancel",
			MeterId:        synthMeterID,
			DeltaMicro:     200,
			IdempotencyKey: "idem-synth-cancel-safety",
			EventTime:      timestamppb.Now(),
		})

		ctxLeader, cancelLeader := context.WithCancel(t.Context())
		defer cancelLeader()

		var respWaiter *ingestv1.IngestUsageResponse
		var errLeader, errWaiter error
		var wg sync.WaitGroup

		wg.Go(func() {
			_, errLeader = handler.IngestUsage(ctxLeader, req)
		})

		<-leaderInAdmit

		wg.Go(func() {
			respWaiter, errWaiter = handler.IngestUsage(t.Context(), req)
		})

		<-waiterAtSingleflight
		synctest.Wait()

		cancelLeader()
		synctest.Wait()
		close(releaseAdmit)
		wg.Wait()

		assertStatusCode(t, errLeader, codes.Canceled)
		if errWaiter != nil || respWaiter == nil || respWaiter.Status != ingestv1.IngestStatus_INGEST_STATUS_ADMITTED {
			t.Fatalf("waiter failed: resp=%v err=%v", respWaiter, errWaiter)
		}
		if err := handler.Drain(t.Context()); err != nil {
			t.Fatalf("Drain failed: %v", err)
		}
	})
}

func TestIngestHandler_SingleflightDoChan_WaiterRespectsContextCancel(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		leaderInAdmit := make(chan struct{})
		releaseAdmit := make(chan struct{})

		adm := new(fakeAdmission{
			admitFn: func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error) {
				close(leaderInAdmit)
				<-releaseAdmit
				return new(domain.AdmissionResult{
					Admitted:     true,
					Remaining:    300000,
					CurrentEpoch: 2,
				}), nil
			},
		})
		handler := NewIngestHandler(adm, new(fakeProducer), nil, nil, nil)

		req := new(ingestv1.IngestUsageRequest{
			TenantId:       uuid.New().String(),
			AccountId:      "acct-synth-dochan",
			MeterId:        synthMeterID,
			DeltaMicro:     150,
			IdempotencyKey: "idem-synth-dochan-001",
			EventTime:      timestamppb.Now(),
		})

		var wg sync.WaitGroup
		var leaderResp *ingestv1.IngestUsageResponse
		var leaderErr error
		wg.Go(func() {
			leaderResp, leaderErr = handler.IngestUsage(t.Context(), req)
		})

		<-leaderInAdmit

		waiterCtx, cancelWaiter := context.WithCancel(t.Context())
		waiterDone := make(chan error, 1)
		go func() {
			_, err := handler.IngestUsage(waiterCtx, req)
			waiterDone <- err
		}()

		synctest.Wait()
		cancelWaiter()

		waiterErr := <-waiterDone
		assertStatusCode(t, waiterErr, codes.Canceled)

		close(releaseAdmit)
		wg.Wait()

		if leaderErr != nil || leaderResp == nil || !leaderResp.GetAdmitted() {
			t.Fatalf("expected leader to complete cleanly after waiter cancel, got resp=%v err=%v", leaderResp, leaderErr)
		}
	})
}

func TestIngestHandler_ServerTime_DeepCopy(t *testing.T) {
	t.Parallel()

	handler := NewIngestHandler(new(fakeAdmission), new(fakeProducer), nil, nil, nil)
	req := new(ingestv1.IngestUsageRequest{
		TenantId:       uuid.New().String(),
		AccountId:      "acct-synth-deep-copy",
		MeterId:        synthMeterID,
		DeltaMicro:     100,
		IdempotencyKey: "idem-synth-deep-copy-001",
		EventTime:      timestamppb.Now(),
	})

	startBarrier := make(chan struct{})
	var wg sync.WaitGroup
	var resp1, resp2 *ingestv1.IngestUsageResponse
	var err1, err2 error

	wg.Go(func() {
		<-startBarrier
		resp1, err1 = handler.IngestUsage(t.Context(), req)
	})
	wg.Go(func() {
		<-startBarrier
		resp2, err2 = handler.IngestUsage(t.Context(), req)
	})

	close(startBarrier)
	wg.Wait()

	if err1 != nil || err2 != nil || resp1.ServerTime == nil || resp2.ServerTime == nil {
		t.Fatalf("unexpected error or nil ServerTime: err1=%v err2=%v", err1, err2)
	}
	if resp1.ServerTime == resp2.ServerTime {
		t.Fatalf("expected distinct ServerTime pointers, got identical %p", resp1.ServerTime)
	}
	orig := resp2.ServerTime.GetSeconds()
	resp1.ServerTime.Seconds += 1000
	if resp2.ServerTime.GetSeconds() != orig {
		t.Fatalf("shallow pointer mutation detected")
	}
}

func TestIngestHandler_CompensatingRefundLiveContextOnProduceTimeout(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name      string
		streaming bool
	}{
		{name: "ingest_usage_produce_timeout_refunds_with_live_context"},
		{name: "ingest_stream_produce_timeout_refunds_with_live_context", streaming: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var refundCtxErr error
			var refundHasDeadline bool
			var refundRemaining time.Duration

			adm := new(fakeAdmission{
				refundFn: func(ctx context.Context, _ uuid.UUID, _, _ string, _ int64, _ bool) error {
					refundCtxErr = ctx.Err()
					if dl, ok := ctx.Deadline(); ok {
						refundHasDeadline = true
						refundRemaining = time.Until(dl)
					}
					return nil
				},
			})
			prod := new(fakeProducer{
				produceFn: func(ctx context.Context, _ *domain.UsageEvent) error {
					<-ctx.Done()
					return ctx.Err()
				},
			})

			cfg := DefaultHandlerConfig()
			cfg.SingleflightTimeout = 10 * time.Millisecond
			handler := NewIngestHandlerWithConfig(adm, prod, nil, nil, nil, cfg)

			tenantID := uuid.New().String()
			now := timestamppb.Now()

			if !tt.streaming {
				_, err := handler.IngestUsage(t.Context(), new(ingestv1.IngestUsageRequest{
					TenantId:       tenantID,
					AccountId:      "acct-synth-refund-ctx",
					MeterId:        synthMeterID,
					DeltaMicro:     100,
					IdempotencyKey: "idem-synth-refund-usage",
					EventTime:      now,
				}))
				assertStatusCode(t, err, codes.Unavailable)
			} else {
				stream := new(fakeIngestStream{
					ctxFn: t.Context,
					requests: []*ingestv1.IngestStreamRequest{
						new(ingestv1.IngestStreamRequest{
							TenantId:       tenantID,
							AccountId:      "acct-synth-refund-ctx",
							MeterId:        synthMeterID,
							DeltaMicro:     100,
							IdempotencyKey: "idem-synth-refund-stream",
							EventTime:      now,
						}),
					},
				})
				err := handler.IngestStream(stream)
				assertStatusCode(t, err, codes.Unavailable)
			}

			if dErr := handler.Drain(t.Context()); dErr != nil {
				t.Fatalf("Drain failed: %v", dErr)
			}

			if adm.refundCalls.Load() != 1 {
				t.Fatalf("expected 1 refund call, got %d", adm.refundCalls.Load())
			}
			if refundCtxErr != nil {
				t.Fatalf("expected live non-expired context in RefundQuota, got ctx.Err()=%v", refundCtxErr)
			}
			if !refundHasDeadline || refundRemaining <= time.Second {
				t.Fatalf("expected fresh bounded refund deadline > 1s, got hasDeadline=%v remaining=%v", refundHasDeadline, refundRemaining)
			}
		})
	}
}

func TestINV01_IdempotencyKeyPropagatedToAdmitAndRefundContext(t *testing.T) {
	t.Parallel()

	const wantKey = "idem-inv01-ctx-001"
	var admitKey, refundKey string
	var admitHasKey, refundHasKey bool

	adm := new(fakeAdmission{
		admitFn: func(ctx context.Context, _ uuid.UUID, _, _ string, _ int64) (*domain.AdmissionResult, error) {
			admitKey, admitHasKey = domain.IdempotencyKeyFromContext(ctx)
			return new(domain.AdmissionResult{Admitted: true, Degraded: true, Remaining: 100, CurrentEpoch: 1}), nil
		},
		refundFn: func(ctx context.Context, _ uuid.UUID, _, _ string, _ int64, _ bool) error {
			refundKey, refundHasKey = domain.IdempotencyKeyFromContext(ctx)
			return nil
		},
	})
	prod := new(fakeProducer{
		produceFn: func(context.Context, *domain.UsageEvent) error {
			return errors.New("kafka down")
		},
	})

	handler := NewIngestHandler(adm, prod, nil, nil, nil)
	_, err := handler.IngestUsage(t.Context(), new(ingestv1.IngestUsageRequest{
		TenantId:       uuid.New().String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		DeltaMicro:     50,
		IdempotencyKey: wantKey,
		EventTime:      timestamppb.Now(),
	}))
	assertStatusCode(t, err, codes.Unavailable)

	if !admitHasKey || admitKey != wantKey {
		t.Fatalf("AdmitEvent ctx idempotency key = (%q, %v), want (%q, true)", admitKey, admitHasKey, wantKey)
	}
	if !refundHasKey || refundKey != wantKey {
		t.Fatalf("RefundQuota ctx idempotency key = (%q, %v), want (%q, true)", refundKey, refundHasKey, wantKey)
	}
}

func TestFCQ001_StreamRecvUnexpectedErrorReturnsUnavailable(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		recvErr  error
		name     string
		wantCode codes.Code
	}{
		{
			name:     "unexpected_io_error_maps_to_unavailable",
			recvErr:  errors.New("unexpected tcp reset"),
			wantCode: codes.Unavailable,
		},
		{
			name:     "raw_context_canceled_maps_to_canceled",
			recvErr:  context.Canceled,
			wantCode: codes.Canceled,
		},
		{
			name:     "raw_context_deadline_maps_to_deadline_exceeded",
			recvErr:  context.DeadlineExceeded,
			wantCode: codes.DeadlineExceeded,
		},
		{
			name:     "grpc_canceled_maps_to_canceled",
			recvErr:  status.Error(codes.Canceled, "client closed"),
			wantCode: codes.Canceled,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			handler := NewIngestHandler(new(fakeAdmission), new(fakeProducer), nil, nil, nil)
			stream := newFakeIngestStream(t, nil, tc.recvErr)
			err := handler.IngestStream(stream)
			assertStatusCode(t, err, tc.wantCode)
		})
	}
}

func TestFTST006_StreamReplayClockSkewInvalidBatchIDAndRefundFailure(t *testing.T) {
	t.Parallel()

	tenantID := uuid.NewV7()
	now := timestamppb.Now()

	t.Run("stream_durable_replay_via_repo", func(t *testing.T) {
		t.Parallel()

		repo := new(stubWindowReader{
			windowID:     synthWindowID,
			windowStatus: domain.WindowStateOpen,
			replayRes: new(domain.AdmissionResult{
				Admitted:     true,
				Replay:       true,
				EventID:      "evt-stream-replay-001",
				Remaining:    333,
				CurrentEpoch: 9,
			}),
		})
		adm := new(fakeAdmission)
		prod := new(fakeProducer)
		handler := NewIngestHandler(adm, prod, repo, nil, nil)

		stream := newFakeIngestStream(t, []*ingestv1.IngestStreamRequest{
			new(ingestv1.IngestStreamRequest{
				TenantId:       tenantID.String(),
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     10,
				IdempotencyKey: "idem-stream-replay-001",
				EventTime:      now,
			}),
		}, nil)
		if err := handler.IngestStream(stream); err != nil {
			t.Fatalf("IngestStream replay failed: %v", err)
		}
		if stream.response.GetSuppressedCount() != 1 || stream.response.GetAdmittedCount() != 0 {
			t.Fatalf("expected suppressed=1 admitted=0, got %+v", stream.response)
		}
		if got := stream.response.GetItemResults()[0]; got.GetTransactionId() != "evt-stream-replay-001" || got.GetRemainingQuota() != 333 || got.GetCurrentEpoch() != 9 {
			t.Fatalf("unexpected stream replay item result: %+v", got)
		}
	})

	t.Run("stream_clock_skew_and_invalid_batch_id_and_nil_item", func(t *testing.T) {
		t.Parallel()

		handler := NewIngestHandler(new(fakeAdmission), new(fakeProducer), nil, nil, nil)
		handler.SetMaxStreamBatch(0)

		var entered atomic.Int32
		handler.SetOnRequestEnter(func() { entered.Add(1) })
		if _, err := handler.IngestUsage(t.Context(), nil); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("expected InvalidArgument on nil req, got %v", err)
		}
		if entered.Load() != 1 {
			t.Fatalf("expected SetOnRequestEnter hook called once, got %d", entered.Load())
		}

		stream := newFakeIngestStream(t, []*ingestv1.IngestStreamRequest{
			nil,
			new(ingestv1.IngestStreamRequest{
				TenantId:       tenantID.String(),
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     10,
				IdempotencyKey: "idem-bad-batch",
				BatchId:        "bad:batch{id}",
				EventTime:      now,
			}),
			new(ingestv1.IngestStreamRequest{
				TenantId:       tenantID.String(),
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     10,
				IdempotencyKey: "idem-future-skew",
				EventTime:      timestamppb.New(now.AsTime().Add(time.Minute)),
			}),
		}, nil)
		if err := handler.IngestStream(stream); err != nil {
			t.Fatalf("IngestStream failed: %v", err)
		}
		if stream.response.GetRejectedCount() != 3 || stream.response.GetOverallStatus() != ingestv1.IngestStatus_INGEST_STATUS_UNSPECIFIED {
			t.Fatalf("unexpected mixed rejection stream response: %+v", stream.response)
		}
		if stream.response.GetItemResults()[2].GetStatus() != ingestv1.IngestStatus_INGEST_STATUS_REJECTED_CLOCK_SKEW {
			t.Fatalf("expected REJECTED_CLOCK_SKEW on item 2, got %v", stream.response.GetItemResults()[2].GetStatus())
		}
	})

	t.Run("in_progress_and_orphaned_wal_produce_fail_and_refund_error", func(t *testing.T) {
		t.Parallel()

		idem := newFakeIdempotencyCoordinator()
		idem.mu.Lock()
		idem.records[fakeIdempotencyKey{tenantID: tenantID, idemKey: "idem-inprog"}] = IdempotencyRecord{
			State:       "IN_PROGRESS",
			Fingerprint: domain.RequestFingerprint(synthAccountID, synthMeterID, 10),
			Nonce:       "nonce-inprog",
		}
		idem.records[fakeIdempotencyKey{tenantID: tenantID, idemKey: "idem-orphan-fail"}] = IdempotencyRecord{
			State:        idempotencyStateFinalized,
			Fingerprint:  domain.RequestFingerprint(synthAccountID, synthMeterID, 10),
			EventID:      "evt-orphan-fail",
			Remaining:    100,
			Epoch:        1,
			WALPersisted: false,
		}
		idem.mu.Unlock()

		adm := new(fakeAdmission{
			refundFn: func(context.Context, uuid.UUID, string, string, int64, bool) error {
				return errors.New("refund failed")
			},
		})
		prod := new(fakeProducer{
			produceFn: func(context.Context, *domain.UsageEvent) error {
				return errors.New("kafka unreachable")
			},
		})
		handler := NewIngestHandler(adm, prod, nil, idem, nil)

		if _, err := handler.IngestUsage(t.Context(), new(ingestv1.IngestUsageRequest{
			TenantId:       tenantID.String(),
			AccountId:      synthAccountID,
			MeterId:        synthMeterID,
			DeltaMicro:     10,
			IdempotencyKey: "idem-inprog",
			EventTime:      now,
		})); status.Code(err) != codes.Aborted {
			t.Fatalf("expected Aborted for IN_PROGRESS unary, got %v", err)
		}

		if _, err := handler.IngestUsage(t.Context(), new(ingestv1.IngestUsageRequest{
			TenantId:       tenantID.String(),
			AccountId:      synthAccountID,
			MeterId:        synthMeterID,
			DeltaMicro:     10,
			IdempotencyKey: "idem-orphan-fail",
			EventTime:      now,
		})); status.Code(err) != codes.Unavailable {
			t.Fatalf("expected Unavailable when orphaned WAL reproduce fails, got %v", err)
		}

		stream := newFakeIngestStream(t, []*ingestv1.IngestStreamRequest{
			new(ingestv1.IngestStreamRequest{
				TenantId:       tenantID.String(),
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     10,
				IdempotencyKey: "idem-inprog",
				EventTime:      now,
			}),
			new(ingestv1.IngestStreamRequest{
				TenantId:       tenantID.String(),
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     10,
				IdempotencyKey: "idem-kafka-fail",
				EventTime:      now,
			}),
		}, nil)
		err := handler.IngestStream(stream)
		assertStatusCode(t, err, codes.Unavailable)
		if adm.refundCalls.Load() != 1 {
			t.Fatalf("expected 1 RefundQuota attempt on stream Kafka failure, got %d", adm.refundCalls.Load())
		}
	})

	t.Run("drain_respects_context_deadline", func(t *testing.T) {
		t.Parallel()

		gate := make(chan struct{})
		entered := make(chan struct{})
		adm := new(fakeAdmission{
			admitFn: func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error) {
				close(entered)
				<-gate
				return new(domain.AdmissionResult{Admitted: true}), nil
			},
		})
		handler := NewIngestHandler(adm, new(fakeProducer), nil, nil, nil)

		done := make(chan error, 1)
		go func() {
			_, err := handler.IngestUsage(t.Context(), new(ingestv1.IngestUsageRequest{
				TenantId:       tenantID.String(),
				AccountId:      synthAccountID,
				MeterId:        synthMeterID,
				DeltaMicro:     10,
				IdempotencyKey: "idem-drain-block",
				EventTime:      now,
			}))
			done <- err
		}()
		<-entered

		drainCtx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
		defer cancel()
		if err := handler.Drain(drainCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded from Drain, got %v", err)
		}
		close(gate)
		if err := <-done; err != nil {
			t.Fatalf("IngestUsage after gate release failed: %v", err)
		}
		if err := handler.Drain(t.Context()); err != nil {
			t.Fatalf("Drain after completion failed: %v", err)
		}
	})
}

func TestFFIN006_OrphanedReservationRepairedWhenRedisIsUp(t *testing.T) {
	t.Parallel()

	tenantID := uuid.NewV7()
	now := timestamppb.Now()
	idem := newFakeIdempotencyCoordinator()
	idem.durableReplay = new(domain.AdmissionResult{
		Admitted:     true,
		Replay:       false,
		Degraded:     true,
		EventID:      "evt-pg-orphan-001",
		Remaining:    888,
		CurrentEpoch: 7,
	})

	var admitCalls atomic.Int32
	adm := new(fakeAdmission{
		admitFn: func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error) {
			admitCalls.Add(1)
			return new(domain.AdmissionResult{Admitted: true, Remaining: 100}), nil
		},
	})
	prod := new(fakeProducer)
	handler := NewIngestHandler(adm, prod, nil, idem, nil)

	resp, err := handler.IngestUsage(t.Context(), new(ingestv1.IngestUsageRequest{
		TenantId:       tenantID.String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		DeltaMicro:     100,
		IdempotencyKey: "idem-pg-orphan-redis-up",
		EventTime:      now,
	}))
	if err != nil {
		t.Fatalf("IngestUsage orphan repair failed: %v", err)
	}
	if admitCalls.Load() != 0 {
		t.Fatalf("expected 0 AdmitEvent calls on orphaned PG reservation repair, got %d", admitCalls.Load())
	}
	if !resp.GetAdmitted() || resp.GetTransactionId() != "evt-pg-orphan-001" || resp.GetRemainingQuota() != 888 || resp.GetCurrentEpoch() != 7 {
		t.Fatalf("unexpected repair response: %+v", resp)
	}
	events := prod.events()
	if len(events) != 1 || events[0].EventID != "evt-pg-orphan-001" || !events[0].Degraded {
		t.Fatalf("expected re-produced Kafka event with Degraded=true, got %+v", events)
	}
	if idem.finalizeCalls.Load() != 1 {
		t.Fatalf("expected FinalizeIdempotency called once after WAL repair, got %d", idem.finalizeCalls.Load())
	}
}

func TestFFUN006_AccountInactiveMapsToFailedPrecondition(t *testing.T) {
	t.Parallel()

	adm := new(fakeAdmission{
		admitFn: func(context.Context, uuid.UUID, string, string, int64) (*domain.AdmissionResult, error) {
			return nil, domain.NewError(domain.CodeAccountInactive, "account suspended")
		},
	})
	handler := NewIngestHandler(adm, new(fakeProducer), nil, nil, nil)
	_, err := handler.IngestUsage(t.Context(), new(ingestv1.IngestUsageRequest{
		TenantId:       uuid.NewV7().String(),
		AccountId:      synthAccountID,
		MeterId:        synthMeterID,
		DeltaMicro:     10,
		IdempotencyKey: "idem-inactive-acct",
		EventTime:      timestamppb.Now(),
	}))
	assertStatusCode(t, err, codes.FailedPrecondition)
}
