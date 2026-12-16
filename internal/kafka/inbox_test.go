package kafka

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

func newTestUsageEvent(t *testing.T, tenantID uuid.UUID, eventID string, amount int64, idemKey string) *domain.UsageEvent {
	t.Helper()
	return new(domain.UsageEvent{
		TenantID:       tenantID,
		EventID:        eventID,
		AccountID:      synthAccountID,
		MeterID:        synthMeterID,
		Amount:         amount,
		IdempotencyKey: idemKey,
		EventTime:      synthEpoch,
		ArrivalTime:    synthEpoch,
	})
}

func gatherCounterTotal(t *testing.T, reg *prometheus.Registry, metricName string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	var total float64
	for _, fam := range families {
		if fam.GetName() != metricName {
			continue
		}
		for _, m := range fam.GetMetric() {
			if c := m.GetCounter(); c != nil {
				total += c.GetValue()
			}
		}
	}
	return total
}

func gatherCounterByLabel(t *testing.T, reg *prometheus.Registry, metricName, labelName, labelVal string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	var total float64
	for _, fam := range families {
		if fam.GetName() != metricName {
			continue
		}
		for _, m := range fam.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == labelName && lp.GetValue() == labelVal {
					if c := m.GetCounter(); c != nil {
						total += c.GetValue()
					}
				}
			}
		}
	}
	return total
}

func TestBatchProcessor_FencingTokenManagement(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		run  func(*testing.T, *BatchProcessor)
		name string
	}{
		{
			name: "default_fencing_token",
			run: func(t *testing.T, proc *BatchProcessor) {
				t.Helper()
				if tok := proc.GetPartitionFencingToken(0); tok != defaultFencingToken {
					t.Fatalf("expected default fencing token %d, got %d", defaultFencingToken, tok)
				}
			},
		},
		{
			name: "set_and_get_partition_token",
			run: func(t *testing.T, proc *BatchProcessor) {
				t.Helper()
				proc.SetPartitionFencingToken(3, 42)
				if tok := proc.GetPartitionFencingToken(3); tok != 42 {
					t.Fatalf("expected fencing token 42 for partition 3, got %d", tok)
				}
			},
		},
		{
			name: "concurrent_token_updates",
			run: func(_ *testing.T, proc *BatchProcessor) {
				var wg sync.WaitGroup
				for i := range 20 {
					part := int32(i % 5)
					wg.Go(func() {
						proc.SetPartitionFencingToken(part, int64(part*10))
					})
					wg.Go(func() {
						_ = proc.GetPartitionFencingToken(part)
					})
				}
				wg.Wait()
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			proc := NewBatchProcessor(nil, nil, synthGroupID, synthTopicName)
			tc.run(t, proc)
		})
	}
}

func TestBatchProcessor_EmptyRecordsReturnsNil(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name    string
		records []*kgo.Record
	}{
		{
			name:    "nil_records",
			records: nil,
		},
		{
			name:    "empty_slice",
			records: []*kgo.Record{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			proc := NewBatchProcessor(nil, nil, synthGroupID, synthTopicName)
			if err := proc.ProcessPartitionBatch(t.Context(), 0, tc.records); err != nil {
				t.Fatalf("expected nil for empty batch, got %v", err)
			}
		})
	}
}

func TestBatchProcessor_ZombieConsumerDetection(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name                               string
		assignedToken, dbToken, lastOffset int64
		partition                          int32
	}{
		{
			name:          "superseded_partition_0",
			partition:     0,
			assignedToken: 5,
			dbToken:       10,
			lastOffset:    100,
		},
		{
			name:          "superseded_partition_2",
			partition:     2,
			assignedToken: 1,
			dbToken:       2,
			lastOffset:    50,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			proc := NewBatchProcessor(nil, nil, synthGroupID, synthTopicName)
			proc.SetPartitionFencingToken(tc.partition, tc.assignedToken)

			tx, _ := newFakeTx(t, tc.dbToken, tc.lastOffset, nil)
			proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
				return tx, nil
			})

			records := []*kgo.Record{
				new(kgo.Record{Partition: tc.partition, Offset: tc.lastOffset + 1, Value: []byte("{}")}),
			}

			err := proc.ProcessPartitionBatch(t.Context(), tc.partition, records)
			if err == nil {
				t.Fatal("expected ErrZombieConsumer, got nil")
			}
			if !errors.Is(err, ErrZombieConsumer) {
				t.Fatalf("expected error wrapping ErrZombieConsumer, got: %v", err)
			}
		})
	}
}

func TestBatchProcessor_SuccessfulBatchProcessing(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name           string
		offsets        []int64
		wantLastOffset int64
		wantRecorded   int
	}{
		{
			name:           "redelivered_offset_skipped_and_new_offset_recorded",
			offsets:        []int64{10, 11},
			wantLastOffset: 11,
			wantRecorded:   1,
		},
		{
			name:           "single_new_offset_recorded",
			offsets:        []int64{12},
			wantLastOffset: 12,
			wantRecorded:   1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			repo := new(fakeInboxRepo)
			codec := NewJSONCodec()
			proc := NewBatchProcessor(repo, codec, synthGroupID, synthTopicName)
			proc.SetPartitionFencingToken(0, 5)

			event := newTestUsageEvent(t, uuid.New(), "evt-synth-001", 1000, "idem-synth-001")
			payload, err := codec.Encode(event)
			if err != nil {
				t.Fatalf("encode failed: %v", err)
			}

			tx, state := newFakeTx(t, 5, 10, nil)
			proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
				return tx, nil
			})

			records := make([]*kgo.Record, len(tc.offsets))
			for i, off := range tc.offsets {
				records[i] = new(kgo.Record{Partition: 0, Offset: off, Value: payload})
			}

			if procErr := proc.ProcessPartitionBatch(t.Context(), 0, records); procErr != nil {
				t.Fatalf("unexpected batch processing error: %v", procErr)
			}

			if !state.isCommitted() {
				t.Fatal("expected transaction to be committed")
			}
			if got := len(repo.recorded()); got != tc.wantRecorded {
				t.Fatalf("expected %d recorded event, got %d", tc.wantRecorded, got)
			}
			inboxes := repo.inboxes()
			if len(inboxes) != 1 {
				t.Fatalf("expected 1 inbox update, got %d", len(inboxes))
			}
			if inboxes[0].LastProcessedOffset != tc.wantLastOffset {
				t.Fatalf("expected last processed offset %d, got %d", tc.wantLastOffset, inboxes[0].LastProcessedOffset)
			}
			if !slices.Contains(state.execs(), trimmedSetTenantSQL) {
				t.Fatal("expected RLS context switch set_config('app.current_tenant_id', ...) to be executed")
			}
		})
	}
}

func TestBatchProcessor_DuplicateEventSuppression(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, idemKey1, idemKey2 string
		wantRecorded             int
		wantConsumed             int64
	}{
		{
			name:         "duplicate_idempotency_key_suppressed",
			idemKey1:     "idem-synth-dup",
			idemKey2:     "idem-synth-dup",
			wantRecorded: 1,
			wantConsumed: 500,
		},
		{
			name:         "distinct_idempotency_keys_both_recorded",
			idemKey1:     "idem-synth-001",
			idemKey2:     "idem-synth-002",
			wantRecorded: 2,
			wantConsumed: 1000,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			repo := new(fakeInboxRepo)
			codec := NewJSONCodec()
			proc := NewBatchProcessor(repo, codec, synthGroupID, synthTopicName)
			proc.SetPartitionFencingToken(0, 5)

			tenantID := uuid.New()
			payload1, err := codec.Encode(newTestUsageEvent(t, tenantID, "evt-synth-dup-001", 500, tc.idemKey1))
			if err != nil {
				t.Fatalf("encode event1 failed: %v", err)
			}
			payload2, err := codec.Encode(newTestUsageEvent(t, tenantID, "evt-synth-dup-002", 500, tc.idemKey2))
			if err != nil {
				t.Fatalf("encode event2 failed: %v", err)
			}

			tx, state := newFakeTx(t, 5, 10, nil)
			proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
				return tx, nil
			})

			records := []*kgo.Record{
				new(kgo.Record{Partition: 0, Offset: 11, Value: payload1}),
				new(kgo.Record{Partition: 0, Offset: 12, Value: payload2}),
			}

			if procErr := proc.ProcessPartitionBatch(t.Context(), 0, records); procErr != nil {
				t.Fatalf("unexpected batch processing error: %v", procErr)
			}

			if !state.isCommitted() {
				t.Fatal("expected transaction to be committed")
			}
			if got := len(repo.recorded()); got != tc.wantRecorded {
				t.Fatalf("expected %d recorded event(s), got %d", tc.wantRecorded, got)
			}
			inc, consumed := repo.quotaStats()
			if inc != tc.wantRecorded {
				t.Fatalf("expected %d quota increment(s), got %d", tc.wantRecorded, inc)
			}
			if consumed != tc.wantConsumed {
				t.Fatalf("expected total consumed %d, got %d", tc.wantConsumed, consumed)
			}
			inboxes := repo.inboxes()
			if len(inboxes) != 1 || inboxes[0].LastProcessedOffset != 12 {
				t.Fatalf("expected consumer inbox offset 12, got %v", inboxes)
			}
		})
	}
}

func TestBatchProcessor_DegradedEventSuppressesDoubleIncrement(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name               string
		wantQuotaIncrement int
		wantTotalConsumed  int64
		degraded           bool
	}{
		{
			name:               "degraded_skips_quota_increment",
			degraded:           true,
			wantQuotaIncrement: 0,
			wantTotalConsumed:  0,
		},
		{
			name:               "non_degraded_increments_quota",
			degraded:           false,
			wantQuotaIncrement: 1,
			wantTotalConsumed:  750,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			repo := new(fakeInboxRepo)
			codec := NewJSONCodec()
			proc := NewBatchProcessor(repo, codec, synthGroupID, synthTopicName)
			proc.SetPartitionFencingToken(0, 5)

			event := newTestUsageEvent(t, uuid.New(), "evt-synth-deg-001", 750, "idem-synth-deg-001")
			event.Degraded = tc.degraded
			payload, err := codec.Encode(event)
			if err != nil {
				t.Fatalf("encode failed: %v", err)
			}

			tx, state := newFakeTx(t, 5, 10, nil)
			proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
				return tx, nil
			})

			records := []*kgo.Record{
				new(kgo.Record{Partition: 0, Offset: 11, Value: payload}),
			}

			if procErr := proc.ProcessPartitionBatch(t.Context(), 0, records); procErr != nil {
				t.Fatalf("unexpected batch processing error: %v", procErr)
			}

			if !state.isCommitted() {
				t.Fatal("expected transaction to be committed")
			}
			if got := len(repo.recorded()); got != 1 {
				t.Fatalf("expected 1 recorded event, got %d", got)
			}
			inc, consumed := repo.quotaStats()
			if inc != tc.wantQuotaIncrement {
				t.Fatalf("expected %d quota increments, got %d", tc.wantQuotaIncrement, inc)
			}
			if consumed != tc.wantTotalConsumed {
				t.Fatalf("expected total consumed %d, got %d", tc.wantTotalConsumed, consumed)
			}
		})
	}
}

func TestBatchProcessor_InFlightClosingWindowRace_ClearsTargetWindowAndRecordsAdjustment(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name         string
		windowStatus domain.WindowState
	}{
		{
			name:         "closed_window_records_late_adjustment",
			windowStatus: domain.WindowStateClosed,
		},
		{
			name:         "archived_window_records_late_adjustment",
			windowStatus: domain.WindowStateArchived,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			repo := new(fakeInboxRepo{
				windowsByID: map[string]*domain.BillingWindow{
					"win-synth-001": new(domain.BillingWindow{
						WindowID: "win-synth-001",
						MeterID:  synthMeterID,
						Status:   tc.windowStatus,
					}),
				},
				effectiveWindow: new(domain.BillingWindow{
					WindowID: "win-synth-002",
					MeterID:  synthMeterID,
					Status:   domain.WindowStateOpen,
				}),
			})
			codec := NewJSONCodec()
			proc := NewBatchProcessor(repo, codec, synthGroupID, synthTopicName)
			proc.SetPartitionFencingToken(0, 1)

			event := newTestUsageEvent(t, uuid.New(), "evt-synth-race-001", 350, "idem-synth-race-001")
			event.TargetWindowID = "win-synth-001"
			payload, err := codec.Encode(event)
			if err != nil {
				t.Fatalf("encode failed: %v", err)
			}

			tx, _ := newFakeTx(t, 1, -1, nil)
			proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
				return tx, nil
			})

			if procErr := proc.ProcessPartitionBatch(t.Context(), 0, []*kgo.Record{new(kgo.Record{Partition: 0, Offset: 0, Value: payload})}); procErr != nil {
				t.Fatalf("unexpected error processing closing-window race event: %v", procErr)
			}

			recorded := repo.recorded()
			if len(recorded) != 1 || recorded[0].TargetWindowID != "" {
				t.Fatalf("expected TargetWindowID cleared to empty/NULL before insert, got %+v", recorded)
			}
			adjustments := repo.adjustments()
			if len(adjustments) != 1 {
				t.Fatalf("expected 1 late adjustment, got %d", len(adjustments))
			}
			adj := adjustments[0]
			if adj.ClosedWindowID != "win-synth-001" || adj.EffectiveWindowID != "win-synth-002" || adj.Amount != 350 {
				t.Fatalf("unexpected late adjustment fields: %+v", adj)
			}
			const (
				uuidVersionByteIdx = 6
				uuidVersionShift   = 4
				uuidVersion7       = 7
			)
			if gotVer := adj.AdjustmentID[uuidVersionByteIdx] >> uuidVersionShift; gotVer != uuidVersion7 {
				t.Fatalf("expected UUIDv7 AdjustmentID, got version %d (%s)", gotVer, adj.AdjustmentID)
			}
		})
	}
}

func TestBatchProcessor_NoWindowSeeded_InsertsNullTargetWithoutLateAdjustment(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, targetWindowID string
	}{
		{
			name:           "empty_target_window_id",
			targetWindowID: "",
		},
		{
			name:           "unknown_stamped_target_window_id",
			targetWindowID: "win-synth-missing",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			repo := new(fakeInboxRepo{resolveNotFound: true})
			codec := NewJSONCodec()
			proc := NewBatchProcessor(repo, codec, synthGroupID, synthTopicName)
			proc.SetPartitionFencingToken(0, 1)

			event := newTestUsageEvent(t, uuid.New(), "evt-synth-nowin-001", 100, "idem-synth-nowin-001")
			event.TargetWindowID = tc.targetWindowID
			payload, err := codec.Encode(event)
			if err != nil {
				t.Fatalf("encode failed: %v", err)
			}

			tx, _ := newFakeTx(t, 1, -1, nil)
			proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
				return tx, nil
			})

			if procErr := proc.ProcessPartitionBatch(t.Context(), 0, []*kgo.Record{new(kgo.Record{Partition: 0, Offset: 0, Value: payload})}); procErr != nil {
				t.Fatalf("unexpected error when no billing window exists: %v", procErr)
			}
			recorded := repo.recorded()
			if len(recorded) != 1 || recorded[0].TargetWindowID != "" {
				t.Fatalf("expected 1 event with empty TargetWindowID, got %+v", recorded)
			}
			if got := len(repo.adjustments()); got != 0 {
				t.Fatalf("expected 0 late adjustments when no window exists, got %d", got)
			}
		})
	}
}

func TestBatchProcessor_MetricsFlushedPostCommitOnly(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		commitErr                                                        error
		name                                                             string
		wantConsumed, wantRedeliveries, wantDuplicates, wantLateAdjusted float64
	}{
		{
			name:             "committed_batch_flushes_exact_counts",
			commitErr:        nil,
			wantConsumed:     3,
			wantRedeliveries: 1,
			wantDuplicates:   1,
			wantLateAdjusted: 1,
		},
		{
			name:             "rolled_back_batch_emits_zero_metrics",
			commitErr:        errors.New("simulated commit failure"),
			wantConsumed:     0,
			wantRedeliveries: 0,
			wantDuplicates:   0,
			wantLateAdjusted: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			reg := prometheus.NewRegistry()
			m := telemetry.NewMetrics(reg)

			repo := new(fakeInboxRepo{
				windowsByID: map[string]*domain.BillingWindow{
					"win-synth-closed": new(domain.BillingWindow{
						WindowID: "win-synth-closed",
						MeterID:  synthMeterID,
						Status:   domain.WindowStateClosed,
					}),
				},
			})
			codec := NewJSONCodec()
			proc := NewBatchProcessor(repo, codec, synthGroupID, synthTopicName)
			proc.SetMetrics(m)
			proc.SetPartitionFencingToken(0, 5)

			tenantID := uuid.New()
			ev := newTestUsageEvent(t, tenantID, "evt-synth-metric-001", 250, "idem-synth-metric-001")
			ev.TargetWindowID = "win-synth-closed"
			payload, err := codec.Encode(ev)
			if err != nil {
				t.Fatalf("encode failed: %v", err)
			}

			tx, _ := newFakeTx(t, 5, 10, func() error {
				return tc.commitErr
			})
			proc.setTxBeginner(func(context.Context) (pgx.Tx, error) {
				return tx, nil
			})

			records := []*kgo.Record{
				new(kgo.Record{Partition: 0, Offset: 10, Value: payload}),
				new(kgo.Record{Partition: 0, Offset: 11, Value: payload}),
				new(kgo.Record{Partition: 0, Offset: 12, Value: payload}),
			}

			procErr := proc.ProcessPartitionBatch(t.Context(), 0, records)
			if tc.commitErr != nil {
				if procErr == nil {
					t.Fatal("expected commit error, got nil")
				}
			} else if procErr != nil {
				t.Fatalf("unexpected error: %v", procErr)
			}

			if got := gatherCounterTotal(t, reg, "lateledger_kafka_consumed_records_total"); got != tc.wantConsumed {
				t.Fatalf("consumed_records_total = %v, want %v", got, tc.wantConsumed)
			}
			if got := gatherCounterByLabel(t, reg, "lateledger_kafka_deduplicated_events_total", "reason", telemetry.DedupReasonRedelivery); got != tc.wantRedeliveries {
				t.Fatalf("redeliveries = %v, want %v", got, tc.wantRedeliveries)
			}
			if got := gatherCounterByLabel(t, reg, "lateledger_kafka_deduplicated_events_total", "reason", telemetry.DedupReasonDuplicateEvent); got != tc.wantDuplicates {
				t.Fatalf("duplicates = %v, want %v", got, tc.wantDuplicates)
			}
			if got := gatherCounterByLabel(t, reg, "lateledger_closer_late_events_total", "status", telemetry.LateEventStatusAdjusted); got != tc.wantLateAdjusted {
				t.Fatalf("late_adjusted = %v, want %v", got, tc.wantLateAdjusted)
			}
		})
	}
}

func TestBatchProcessor_MultiTenantDeterministicOrder(t *testing.T) {
	t.Parallel()

	tenantHigh := uuid.MustParse("ffffffff-ffff-4fff-8fff-ffffffffffff")
	tenantMid := uuid.MustParse("88888888-8888-4888-8888-888888888888")
	tenantLow := uuid.MustParse("11111111-1111-4111-8111-111111111111")
	wantOrder := [...]string{tenantLow.String(), tenantMid.String(), tenantHigh.String()}

	codec := NewJSONCodec()
	inputs := [...]struct {
		eventID, idemKey string
		tenantID         uuid.UUID
		offset           int64
	}{
		{tenantID: tenantHigh, eventID: "evt-synth-hi", idemKey: "idem-synth-hi", offset: 1},
		{tenantID: tenantLow, eventID: "evt-synth-lo", idemKey: "idem-synth-lo", offset: 2},
		{tenantID: tenantMid, eventID: "evt-synth-md", idemKey: "idem-synth-md", offset: 3},
	}

	records := make([]*kgo.Record, len(inputs))
	for i, in := range inputs {
		payload, encErr := codec.Encode(newTestUsageEvent(t, in.tenantID, in.eventID, 100, in.idemKey))
		if encErr != nil {
			t.Fatalf("encode %s: %v", in.eventID, encErr)
		}
		records[i] = new(kgo.Record{Partition: 0, Offset: in.offset, Value: payload})
	}

	var appliedTenants []string
	tx := new(stubTx{
		defaultRow: new(stubRow{token: 1, lastOffset: -1, hasStatic: true}),
		execFunc: func(query string, args ...any) (pgconn.CommandTag, error) {
			if query == trimmedSetTenantSQL && len(args) == 1 {
				if tenantStr, ok := args[0].(string); ok {
					appliedTenants = append(appliedTenants, tenantStr)
				}
			}
			return staticStubTag, nil
		},
	})

	repo := new(fakeInboxRepo)
	proc := NewBatchProcessor(repo, codec, synthGroupID, synthTopicName)
	proc.SetPartitionFencingToken(0, 1)
	proc.setTxBeginner(func(context.Context) (pgx.Tx, error) { return tx, nil })

	if procErr := proc.ProcessPartitionBatch(t.Context(), 0, records); procErr != nil {
		t.Fatalf("ProcessPartitionBatch failed: %v", procErr)
	}
	if !slices.Equal(appliedTenants, wantOrder[:]) {
		t.Fatalf("tenant RLS order = %v, want sorted %v", appliedTenants, wantOrder[:])
	}
}

func TestBatchProcessor_SerializationConflictPropagation(t *testing.T) {
	t.Parallel()

	pg40001 := new(pgconn.PgError{Code: postgres.SQLStateSerializationFailure, Message: "could not serialize access"})

	tests := [...]struct {
		setup func(*testing.T, *BatchProcessor)
		name  string
	}{
		{
			name: "lock_inbox_40001",
			setup: func(_ *testing.T, proc *BatchProcessor) {
				tx := new(stubTx{
					defaultRow: new(stubRow{
						scanFunc: func(...any) error { return pg40001 },
					}),
				})
				proc.setTxBeginner(func(context.Context) (pgx.Tx, error) { return tx, nil })
			},
		},
		{
			name: "tx_commit_40001",
			setup: func(t *testing.T, proc *BatchProcessor) {
				t.Helper()
				tx, _ := newFakeTx(t, 1, -1, func() error { return pg40001 })
				proc.setTxBeginner(func(context.Context) (pgx.Tx, error) { return tx, nil })
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			reg := prometheus.NewRegistry()
			m := telemetry.NewMetrics(reg)

			repo := new(fakeInboxRepo)
			codec := NewJSONCodec()
			proc := NewBatchProcessor(repo, codec, synthGroupID, synthTopicName)
			proc.SetMetrics(m)
			proc.SetPartitionFencingToken(0, 1)
			tc.setup(t, proc)

			payload, err := codec.Encode(newTestUsageEvent(t, uuid.New(), "evt-40001-prop", 100, "idem-40001-prop"))
			if err != nil {
				t.Fatalf("encode: %v", err)
			}

			procErr := proc.ProcessPartitionBatch(t.Context(), 0, []*kgo.Record{
				new(kgo.Record{Partition: 0, Offset: 1, Value: payload}),
			})
			if procErr == nil {
				t.Fatal("expected 40001 error, got nil")
			}
			if !IsSerializationConflict(procErr) {
				t.Fatalf("IsSerializationConflict(%v) = false, want true", procErr)
			}
			if !errors.Is(procErr, ErrSerializationConflict) {
				t.Fatalf("errors.Is(%v, ErrSerializationConflict) = false", procErr)
			}
			if got := gatherCounterTotal(t, reg, "lateledger_kafka_consumed_records_total"); got != 0 {
				t.Fatalf("expected 0 consumed metrics on rolled-back 40001 batch, got %v", got)
			}
		})
	}
}

func TestBatchProcessor_CrossTierReservationSettlement_AvoidsDoubleCount(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	idemKey := "idem-cross-tier-01"
	resKey := tenantID.String() + ":" + synthAccountID + ":" + idemKey

	repo := new(fakeInboxRepo{
		committedReservations: map[string]bool{
			resKey: true,
		},
	})
	codec := NewJSONCodec()
	proc := NewBatchProcessor(repo, codec, synthGroupID, synthTopicName)
	proc.SetPartitionFencingToken(0, 1)

	ev := newTestUsageEvent(t, tenantID, "evt-cross-tier-01", 500, idemKey)
	ev.Degraded = false
	processSingleTestEvent(t, proc, codec, ev)

	inc, consumed := repo.quotaStats()
	if inc != 0 || consumed != 0 {
		t.Fatalf("F-FIN-003 VIOLATION: expected 0 quota increments when COMMITTED reservation settled, got inc=%d consumed=%d", inc, consumed)
	}
	if !repo.settledReservations[resKey] {
		t.Fatal("expected COMMITTED reservation to transition to SETTLED")
	}
}

func processSingleTestEvent(t *testing.T, proc *BatchProcessor, codec *JSONCodec, ev *domain.UsageEvent) {
	t.Helper()
	payload, err := codec.Encode(ev)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	tx, _ := newFakeTx(t, 1, -1, nil)
	proc.setTxBeginner(func(context.Context) (pgx.Tx, error) { return tx, nil })
	if procErr := proc.ProcessPartitionBatch(t.Context(), 0, []*kgo.Record{
		new(kgo.Record{Partition: 0, Offset: 1, Value: payload}),
	}); procErr != nil {
		t.Fatalf("ProcessPartitionBatch failed: %v", procErr)
	}
}

func TestBatchProcessor_LazyWindowProvisioning_And_MeterMismatchResolution(t *testing.T) {
	t.Parallel()

	t.Run("lazy_provision_when_missing_open_window", func(t *testing.T) {
		t.Parallel()

		tenantID := uuid.New()
		repo := new(fakeInboxRepo{
			resolveNotFound: true,
			metersByID: map[string]*domain.Meter{
				synthMeterID: new(domain.Meter{
					TenantID:       tenantID,
					MeterID:        synthMeterID,
					ResetFrequency: domain.ResetFrequencyHourly,
				}),
			},
		})
		codec := NewJSONCodec()
		proc := NewBatchProcessor(repo, codec, synthGroupID, synthTopicName)
		proc.SetPartitionFencingToken(0, 1)

		ev := newTestUsageEvent(t, tenantID, "evt-lazy-win-01", 100, "idem-lazy-win-01")
		processSingleTestEvent(t, proc, codec, ev)

		wantWinID := domain.CanonicalWindowID(synthMeterID, synthEpoch)
		recorded := repo.recorded()
		if len(recorded) != 1 || recorded[0].TargetWindowID != wantWinID {
			t.Fatalf("F-CRD-001 VIOLATION: expected lazily provisioned window %q, got %+v", wantWinID, recorded)
		}
	})

	t.Run("ignores_stamped_window_from_different_meter", func(t *testing.T) {
		t.Parallel()

		tenantID := uuid.New()
		repo := new(fakeInboxRepo{
			windowsByID: map[string]*domain.BillingWindow{
				"win-other-meter": new(domain.BillingWindow{
					TenantID: tenantID,
					WindowID: "win-other-meter",
					MeterID:  "meter-other",
					Status:   domain.WindowStateOpen,
				}),
			},
			resolvedWindow: new(domain.BillingWindow{
				TenantID: tenantID,
				WindowID: "win-exact-meter",
				MeterID:  synthMeterID,
				Status:   domain.WindowStateOpen,
			}),
		})
		codec := NewJSONCodec()
		proc := NewBatchProcessor(repo, codec, synthGroupID, synthTopicName)
		proc.SetPartitionFencingToken(0, 1)

		ev := newTestUsageEvent(t, tenantID, "evt-mismatch-01", 100, "idem-mismatch-01")
		ev.TargetWindowID = "win-other-meter"
		processSingleTestEvent(t, proc, codec, ev)

		recorded := repo.recorded()
		if len(recorded) != 1 || recorded[0].TargetWindowID != "win-exact-meter" {
			t.Fatalf("F-FIN-007 VIOLATION: expected meter-scoped window 'win-exact-meter', got %+v", recorded)
		}
	})
}

func TestBatchProcessor_PerRecordTraceContextPreservedToDB(t *testing.T) {
	tp := sdktrace.NewTracerProvider()
	t.Cleanup(func() {
		_ = tp.Shutdown(context.WithoutCancel(t.Context()))
	})
	prevTP := otel.GetTracerProvider()
	prevProp := otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	t.Cleanup(func() {
		otel.SetTracerProvider(prevTP)
		otel.SetTextMapPropagator(prevProp)
	})

	repo := new(fakeInboxRepo)
	codec := NewJSONCodec()
	proc := NewBatchProcessor(repo, codec, synthGroupID, synthTopicName)
	proc.SetPartitionFencingToken(0, 1)

	tenantID := uuid.New()
	ev1 := newTestUsageEvent(t, tenantID, "evt-trace-01", 100, "idem-trace-01")
	ev1.Metadata = `{"model":"gpt-4","region":"us-east"}`
	ev2 := newTestUsageEvent(t, tenantID, "evt-trace-02", 200, "idem-trace-02")
	ev2.Metadata = `{"model":"claude","region":"eu-west"}`

	p1, err := codec.Encode(ev1)
	if err != nil {
		t.Fatalf("encode ev1: %v", err)
	}
	p2, err := codec.Encode(ev2)
	if err != nil {
		t.Fatalf("encode ev2: %v", err)
	}

	const (
		traceID1     = "11111111111111111111111111111111"
		traceID2     = "22222222222222222222222222222222"
		traceparent1 = "00-" + traceID1 + "-1111111111111111-01"
		traceparent2 = "00-" + traceID2 + "-2222222222222222-01"
	)

	tx, _ := newFakeTx(t, 1, -1, nil)
	proc.setTxBeginner(func(context.Context) (pgx.Tx, error) { return tx, nil })

	records := []*kgo.Record{
		new(kgo.Record{
			Partition: 0,
			Offset:    1,
			Value:     p1,
			Headers:   []kgo.RecordHeader{{Key: traceParentHeaderKey, Value: []byte(traceparent1)}},
		}),
		new(kgo.Record{
			Partition: 0,
			Offset:    2,
			Value:     p2,
			Headers:   []kgo.RecordHeader{{Key: traceParentHeaderKey, Value: []byte(traceparent2)}},
		}),
	}

	if procErr := proc.ProcessPartitionBatch(t.Context(), 0, records); procErr != nil {
		t.Fatalf("ProcessPartitionBatch failed: %v", procErr)
	}

	if !slices.Equal(repo.recordedTraceIDs, []string{traceID1, traceID2}) {
		t.Fatalf("F-CON-005 VIOLATION: InsertUsageEvent traceIDs = %v, want [%s %s]", repo.recordedTraceIDs, traceID1, traceID2)
	}
	if !slices.Equal(repo.boundTraceparents, []string{traceparent1, traceparent2}) {
		t.Fatalf("F-CON-005 VIOLATION: BindTxSessionContext traceparents = %v, want [%s %s]", repo.boundTraceparents, traceparent1, traceparent2)
	}
	recorded := repo.recorded()
	if len(recorded) != 2 || recorded[0].Metadata != ev1.Metadata || recorded[1].Metadata != ev2.Metadata {
		t.Fatalf("F-FUN-002 VIOLATION: metadata not preserved cleanly: %+v", recorded)
	}
}

func TestBatchProcessor_AnnotatesInboxAndSetTenantSQL_FNEW004(t *testing.T) {
	t.Parallel()

	traceID, err := trace.TraceIDFromHex(synthTraceIDHex)
	if err != nil {
		t.Fatalf("parse trace ID: %v", err)
	}
	spanID, err := trace.SpanIDFromHex(synthSpanIDHex)
	if err != nil {
		t.Fatalf("parse span ID: %v", err)
	}
	tracedCtx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	}))
	wantPrefix := "/* traceparent='" + synthTraceParentHex + "' */ "

	codec := NewJSONCodec()
	payload, encErr := codec.Encode(newTestUsageEvent(t, uuid.New(), "evt-annot-01", 100, "idem-annot-01"))
	if encErr != nil {
		t.Fatalf("encode failed: %v", encErr)
	}
	records := []*kgo.Record{new(kgo.Record{Partition: 0, Offset: 1, Value: payload})}

	var gotQueryRowSQL string
	var gotExecSQLs []string
	tx := new(stubTx{
		queryRowFunc: func(query string, _ ...any) pgx.Row {
			gotQueryRowSQL = query
			return new(stubRow{token: 1, lastOffset: -1, hasStatic: true})
		},
		execFunc: func(query string, _ ...any) (pgconn.CommandTag, error) {
			gotExecSQLs = append(gotExecSQLs, query)
			return staticStubTag, nil
		},
	})

	repo := new(fakeInboxRepo)
	proc := NewBatchProcessor(repo, codec, synthGroupID, synthTopicName)
	proc.SetPartitionFencingToken(0, 1)
	proc.setTxBeginner(func(context.Context) (pgx.Tx, error) { return tx, nil })

	if procErr := proc.ProcessPartitionBatch(tracedCtx, 0, records); procErr != nil {
		t.Fatalf("ProcessPartitionBatch failed: %v", procErr)
	}

	if gotQueryRowSQL != wantPrefix+lockInboxSQL {
		t.Fatalf("F-NEW-004 VIOLATION: lock_inbox SQL = %q, want prefix %q", gotQueryRowSQL, wantPrefix)
	}
	if !slices.Contains(gotExecSQLs, wantPrefix+trimmedSetTenantSQL) {
		t.Fatalf("F-NEW-004 VIOLATION: set_tenant SQL missing traceparent annotation in %v", gotExecSQLs)
	}
}
