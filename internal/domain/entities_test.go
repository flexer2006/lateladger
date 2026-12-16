package domain_test

import (
	jsonv2 "encoding/json/v2"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"
	"uuid"

	"github.com/flexer2006/lateledger/internal/domain"
)

var fixedTestTime = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

type validationCase[T any] struct {
	wantErr    error
	mutate     func(*T)
	name       string
	wantAnyErr bool
}

type transitionCase[S comparable] struct {
	wantErr  error
	from, to S
	name     string
}

func runValidationTests[T any](
	t *testing.T,
	prefix string,
	base T,
	validate func(*T) error,
	cases []validationCase[T],
) {
	t.Helper()

	for _, tc := range cases {
		subName := tc.name
		if prefix != "" {
			subName = prefix + "/" + tc.name
		}
		t.Run(subName, func(t *testing.T) {
			t.Parallel()

			val := base
			if tc.mutate != nil {
				tc.mutate(&val)
			}
			err := validate(&val)
			if tc.wantAnyErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected error %v, got %v", tc.wantErr, err)
			}
		})
	}
}

func standardLifecycleTransitions[S comparable](active, suspended, terminated S) []transitionCase[S] {
	return []transitionCase[S]{
		{
			name:    "active_to_suspended",
			from:    active,
			to:      suspended,
			wantErr: nil,
		},
		{
			name:    "suspended_to_active",
			from:    suspended,
			to:      active,
			wantErr: nil,
		},
		{
			name:    "active_to_terminated",
			from:    active,
			to:      terminated,
			wantErr: nil,
		},
		{
			name:    "terminated_to_active_rejected",
			from:    terminated,
			to:      active,
			wantErr: domain.ErrInvalidStateTransition,
		},
	}
}

func runStatusTransitions[T any, S comparable](
	t *testing.T,
	base T,
	setStatus func(*T, S),
	transition func(*T, S) error,
	getStatus func(*T) S,
	cases []transitionCase[S],
	after func(*testing.T, transitionCase[S], *T),
) {
	t.Helper()

	for _, tc := range cases {
		t.Run("transition/"+tc.name, func(t *testing.T) {
			t.Parallel()

			entity := base
			setStatus(&entity, tc.from)
			err := transition(&entity, tc.to)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected error %v, got %v", tc.wantErr, err)
			}
			if tc.wantErr == nil && getStatus(&entity) != tc.to {
				t.Errorf("expected status %v, got %v", tc.to, getStatus(&entity))
			}
			if after != nil {
				after(t, tc, &entity)
			}
		})
	}
}

func assertJSONRoundtrip[T any](t *testing.T, original *T, check func(got, want *T)) {
	t.Helper()

	data, err := jsonv2.Marshal(original)
	if err != nil {
		t.Fatalf("failed marshaling: %v", err)
	}
	decoded := new(T)
	if unmarshalErr := jsonv2.Unmarshal(data, decoded); unmarshalErr != nil {
		t.Fatalf("failed unmarshaling: %v", unmarshalErr)
	}
	check(decoded, original)
}

func TestTenant_ValidationAndTransitions(t *testing.T) {
	t.Parallel()

	validTenant := domain.Tenant{
		TenantID:  uuid.New(),
		Name:      "tenant-fixture-001",
		Status:    domain.TenantStatusActive,
		CreatedAt: fixedTestTime,
		UpdatedAt: fixedTestTime,
	}

	runValidationTests(t, "validation", validTenant, (*domain.Tenant).Validate, []validationCase[domain.Tenant]{
		{name: "valid"},
		{name: "invalid_nil_tenant_id", mutate: func(m *domain.Tenant) { m.TenantID = uuid.Nil() }, wantErr: domain.ErrInvalidTenantID},
		{name: "invalid_empty_name", mutate: func(m *domain.Tenant) { m.Name = "   " }, wantErr: domain.ErrEmptyName},
		{name: "invalid_status", mutate: func(m *domain.Tenant) { m.Status = "UNKNOWN" }, wantErr: domain.ErrInvalidStatus},
	})

	runStatusTransitions(
		t,
		validTenant,
		func(e *domain.Tenant, s domain.TenantStatus) { e.Status = s },
		(*domain.Tenant).TransitionTo,
		func(e *domain.Tenant) domain.TenantStatus { return e.Status },
		standardLifecycleTransitions(domain.TenantStatusActive, domain.TenantStatusSuspended, domain.TenantStatusTerminated),
		nil,
	)
}

func TestAccount_ValidationAndTransitions(t *testing.T) {
	t.Parallel()

	validAccount := domain.Account{
		TenantID:       uuid.New(),
		AccountID:      "acct-synth-001",
		Name:           "acct-label-001",
		Status:         domain.AccountStatusActive,
		Currency:       "XTS",
		AdmissionEpoch: 1,
		CreatedAt:      fixedTestTime,
		UpdatedAt:      fixedTestTime,
	}

	runValidationTests(t, "validation", validAccount, (*domain.Account).Validate, []validationCase[domain.Account]{
		{name: "valid"},
		{name: "invalid_nil_tenant_id", mutate: func(a *domain.Account) { a.TenantID = uuid.Nil() }, wantErr: domain.ErrInvalidTenantID},
		{name: "invalid_empty_account_id", mutate: func(a *domain.Account) { a.AccountID = "" }, wantErr: domain.ErrEmptyAccountID},
		{name: "invalid_empty_name", mutate: func(a *domain.Account) { a.Name = "  " }, wantErr: domain.ErrEmptyName},
		{name: "invalid_currency_length", mutate: func(a *domain.Account) { a.Currency = "XT" }, wantErr: domain.ErrInvalidCurrency},
		{name: "invalid_status", mutate: func(a *domain.Account) { a.Status = "BOGUS_STATUS" }, wantErr: domain.ErrInvalidStatus},
		{name: "invalid_non_positive_epoch", mutate: func(a *domain.Account) { a.AdmissionEpoch = 0 }, wantErr: domain.ErrInvalidAdmissionEpoch},
	})

	runStatusTransitions(
		t,
		validAccount,
		func(e *domain.Account, s domain.AccountStatus) { e.Status = s },
		(*domain.Account).TransitionTo,
		func(e *domain.Account) domain.AccountStatus { return e.Status },
		standardLifecycleTransitions(domain.AccountStatusActive, domain.AccountStatusSuspended, domain.AccountStatusTerminated),
		nil,
	)
}

func TestMeter_Validation(t *testing.T) {
	t.Parallel()

	validMeter := domain.Meter{
		TenantID:       uuid.New(),
		MeterID:        "meter-synth-001",
		Name:           "meter-label-001",
		Unit:           "unit-synth",
		ResetFrequency: domain.ResetFrequencyMonthly,
		AllowOverage:   true,
		OverageLimit:   -1000000,
		CreatedAt:      fixedTestTime,
	}

	runValidationTests(t, "", validMeter, (*domain.Meter).Validate, []validationCase[domain.Meter]{
		{name: "valid"},
		{name: "invalid_nil_tenant_id", mutate: func(m *domain.Meter) { m.TenantID = uuid.Nil() }, wantErr: domain.ErrInvalidTenantID},
		{name: "invalid_empty_meter_id", mutate: func(m *domain.Meter) { m.MeterID = "" }, wantErr: domain.ErrEmptyMeterID},
		{name: "invalid_empty_unit", mutate: func(m *domain.Meter) { m.Unit = "" }, wantErr: domain.ErrEmptyUnit},
		{name: "invalid_reset_freq", mutate: func(m *domain.Meter) { m.ResetFrequency = "YEARLY" }, wantErr: domain.ErrInvalidResetFreq},
		{name: "invalid_positive_overage_limit", mutate: func(m *domain.Meter) { m.OverageLimit = 100 }, wantErr: domain.ErrInvalidOverageLimit},
	})
}

func TestQuotaBalance_Validation(t *testing.T) {
	t.Parallel()

	validBalance := domain.QuotaBalance{
		TenantID:         uuid.New(),
		AccountID:        "acct-synth-001",
		MeterID:          "meter-synth-001",
		AllocatedAmount:  1000000,
		ConsumedAmount:   250000,
		RemainingAmount:  750000,
		Version:          1,
		LastReconciledAt: fixedTestTime,
	}

	runValidationTests(t, "", validBalance, (*domain.QuotaBalance).Validate, []validationCase[domain.QuotaBalance]{
		{name: "valid"},
		{name: "negative_allocation", mutate: func(b *domain.QuotaBalance) { b.AllocatedAmount = -10 }, wantErr: domain.ErrNegativeAllocation},
		{name: "negative_consumed", mutate: func(b *domain.QuotaBalance) { b.ConsumedAmount = -5 }, wantErr: domain.ErrNegativeConsumed},
	})
}

func TestUsageEvent_Validation(t *testing.T) {
	t.Parallel()

	validEvent := domain.UsageEvent{
		TenantID:       uuid.New(),
		EventID:        "evt-synth-001",
		AccountID:      "acct-synth-001",
		MeterID:        "meter-synth-001",
		Amount:         100,
		IdempotencyKey: "idem-synth-001",
		EventTime:      fixedTestTime,
		ArrivalTime:    fixedTestTime,
		TargetWindowID: "win-synth-001",
		TraceContext:   "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01",
		Status:         domain.UsageEventStatusAccepted,
		CreatedAt:      fixedTestTime,
	}

	runValidationTests(t, "", validEvent, (*domain.UsageEvent).Validate, []validationCase[domain.UsageEvent]{
		{name: "valid"},
		{name: "non_positive_amount", mutate: func(e *domain.UsageEvent) { e.Amount = 0 }, wantErr: domain.ErrNonPositiveAmount},
		{name: "empty_idempotency_key", mutate: func(e *domain.UsageEvent) { e.IdempotencyKey = "" }, wantErr: domain.ErrEmptyIdempotencyKey},
		{name: "idempotency_key_too_long", mutate: func(e *domain.UsageEvent) { e.IdempotencyKey = strings.Repeat("x", 129) }, wantErr: domain.ErrIdempotencyKeyTooLong},
		{name: "invalid_status", mutate: func(e *domain.UsageEvent) { e.Status = "BOGUS_STATUS" }, wantErr: domain.ErrInvalidStatus},
		{name: "empty_account_id", mutate: func(e *domain.UsageEvent) { e.AccountID = "  " }, wantErr: domain.ErrEmptyAccountID},
		{name: "empty_meter_id", mutate: func(e *domain.UsageEvent) { e.MeterID = "  " }, wantErr: domain.ErrEmptyMeterID},
		{name: "empty_event_id", mutate: func(e *domain.UsageEvent) { e.EventID = "  " }, wantErr: domain.ErrEmptyEventID},
		{name: "nil_tenant_id", mutate: func(e *domain.UsageEvent) { e.TenantID = uuid.Nil() }, wantErr: domain.ErrInvalidTenantID},
	})
}

func TestBillingWindow_ValidationAndTransitions(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	watermark := end.Add(15 * time.Minute)

	validWindow := domain.BillingWindow{
		TenantID:           uuid.New(),
		WindowID:           "win-synth-001",
		MeterID:            "meter-synth-001",
		StartTime:          start,
		EndTime:            end,
		WatermarkTime:      watermark,
		GracePeriodSeconds: 900,
		Status:             domain.WindowStateInit,
		CreatedAt:          fixedTestTime,
	}

	runValidationTests(t, "validation", validWindow, (*domain.BillingWindow).Validate, []validationCase[domain.BillingWindow]{
		{name: "valid"},
		{name: "invalid_window_bounds", mutate: func(w *domain.BillingWindow) { w.EndTime = start }, wantErr: domain.ErrInvalidWindowBounds},
		{name: "invalid_watermark", mutate: func(w *domain.BillingWindow) { w.WatermarkTime = end.Add(-1 * time.Minute) }, wantErr: domain.ErrInvalidWatermark},
		{name: "negative_grace_period", mutate: func(w *domain.BillingWindow) { w.GracePeriodSeconds = -10 }, wantErr: domain.ErrNegativeGracePeriod},
		{name: "invalid_status", mutate: func(w *domain.BillingWindow) { w.Status = "BOGUS_STATUS" }, wantErr: domain.ErrInvalidStatus},
		{name: "empty_window_id", mutate: func(w *domain.BillingWindow) { w.WindowID = "  " }, wantErr: domain.ErrEmptyWindowID},
		{name: "empty_meter_id", mutate: func(w *domain.BillingWindow) { w.MeterID = "  " }, wantErr: domain.ErrEmptyMeterID},
		{name: "nil_tenant_id", mutate: func(w *domain.BillingWindow) { w.TenantID = uuid.Nil() }, wantErr: domain.ErrInvalidTenantID},
	})

	runStatusTransitions(
		t,
		validWindow,
		func(e *domain.BillingWindow, s domain.WindowState) { e.Status = s },
		(*domain.BillingWindow).TransitionTo,
		func(e *domain.BillingWindow) domain.WindowState { return e.Status },
		[]transitionCase[domain.WindowState]{
			{name: "init_to_open", from: domain.WindowStateInit, to: domain.WindowStateOpen},
			{name: "open_to_pending_close", from: domain.WindowStateOpen, to: domain.WindowStatePendingClose},
			{name: "pending_close_to_closed_sets_closed_at", from: domain.WindowStatePendingClose, to: domain.WindowStateClosed},
			{name: "closed_to_open_rejected", from: domain.WindowStateClosed, to: domain.WindowStateOpen, wantErr: domain.ErrInvalidStateTransition},
			{name: "closed_to_archived", from: domain.WindowStateClosed, to: domain.WindowStateArchived},
			{name: "archived_to_open_rejected", from: domain.WindowStateArchived, to: domain.WindowStateOpen, wantErr: domain.ErrInvalidStateTransition},
		},
		func(t *testing.T, tc transitionCase[domain.WindowState], win *domain.BillingWindow) {
			if tc.to == domain.WindowStateClosed && tc.wantErr == nil && win.ClosedAt == nil {
				t.Error("expected ClosedAt to be set upon closing")
			}
		},
	)
}

func TestWindowSnapshot_Validation(t *testing.T) {
	t.Parallel()

	validSnap := domain.WindowSnapshot{
		SnapshotID:      uuid.New(),
		TenantID:        uuid.New(),
		WindowID:        "win-synth-001",
		AccountID:       "acct-synth-001",
		MeterID:         "meter-synth-001",
		TotalAmount:     1250000,
		EventCount:      350,
		PayloadChecksum: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		ClosedAt:        fixedTestTime,
		ClosedBy:        "closer-synth-001",
		CreatedAt:       fixedTestTime,
	}

	runValidationTests(t, "", validSnap, (*domain.WindowSnapshot).Validate, []validationCase[domain.WindowSnapshot]{
		{name: "valid"},
		{name: "invalid_checksum_length", mutate: func(s *domain.WindowSnapshot) { s.PayloadChecksum = "short" }, wantAnyErr: true},
		{name: "negative_total_amount", mutate: func(s *domain.WindowSnapshot) { s.TotalAmount = -1 }, wantErr: domain.ErrNegativeTotalAmount},
		{name: "empty_account_id", mutate: func(s *domain.WindowSnapshot) { s.AccountID = "  " }, wantErr: domain.ErrEmptyAccountID},
		{name: "empty_meter_id", mutate: func(s *domain.WindowSnapshot) { s.MeterID = "  " }, wantErr: domain.ErrEmptyMeterID},
		{name: "empty_window_id", mutate: func(s *domain.WindowSnapshot) { s.WindowID = "  " }, wantErr: domain.ErrEmptyWindowID},
		{name: "nil_tenant_id", mutate: func(s *domain.WindowSnapshot) { s.TenantID = uuid.Nil() }, wantErr: domain.ErrInvalidTenantID},
		{name: "nil_snapshot_id", mutate: func(s *domain.WindowSnapshot) { s.SnapshotID = uuid.Nil() }, wantErr: domain.ErrInvalidSnapshotID},
		{name: "negative_event_count", mutate: func(s *domain.WindowSnapshot) { s.EventCount = -1 }, wantErr: domain.ErrNegativeEventCount},
	})
}

func TestLateAdjustment_Validation(t *testing.T) {
	t.Parallel()

	validAdj := domain.LateAdjustment{
		AdjustmentID:      uuid.New(),
		TenantID:          uuid.New(),
		SourceEventID:     "evt-synth-001",
		ClosedWindowID:    "win-synth-001",
		EffectiveWindowID: "win-synth-002",
		AccountID:         "acct-synth-001",
		MeterID:           "meter-synth-001",
		Amount:            5000,
		Reason:            domain.AdjustmentReasonLateArrival,
		CreatedAt:         fixedTestTime,
	}

	runValidationTests(t, "", validAdj, (*domain.LateAdjustment).Validate, []validationCase[domain.LateAdjustment]{
		{name: "valid"},
		{name: "zero_adjustment_amount", mutate: func(a *domain.LateAdjustment) { a.Amount = 0 }, wantErr: domain.ErrZeroAdjustmentAmount},
		{name: "empty_account_id", mutate: func(a *domain.LateAdjustment) { a.AccountID = "  " }, wantErr: domain.ErrEmptyAccountID},
		{name: "empty_meter_id", mutate: func(a *domain.LateAdjustment) { a.MeterID = "  " }, wantErr: domain.ErrEmptyMeterID},
		{name: "nil_adjustment_id", mutate: func(a *domain.LateAdjustment) { a.AdjustmentID = uuid.Nil() }, wantErr: domain.ErrInvalidAdjustmentID},
		{name: "nil_tenant_id", mutate: func(a *domain.LateAdjustment) { a.TenantID = uuid.Nil() }, wantErr: domain.ErrInvalidTenantID},
		{name: "empty_source_event_id", mutate: func(a *domain.LateAdjustment) { a.SourceEventID = "  " }, wantErr: domain.ErrEmptyEventID},
		{name: "empty_closed_window_id", mutate: func(a *domain.LateAdjustment) { a.ClosedWindowID = "  " }, wantErr: domain.ErrEmptyClosedWindowID},
		{name: "empty_effective_window_id", mutate: func(a *domain.LateAdjustment) { a.EffectiveWindowID = "  " }, wantErr: domain.ErrEmptyEffectiveWindowID},
		{name: "invalid_adjustment_reason", mutate: func(a *domain.LateAdjustment) { a.Reason = "INVALID_REASON" }, wantErr: domain.ErrInvalidAdjustmentReason},
	})
}

func TestKafkaConsumerInbox_Validation(t *testing.T) {
	t.Parallel()

	validInbox := domain.KafkaConsumerInbox{
		ConsumerGroup:       "group-synth-001",
		Topic:               "topic-synth-001",
		Partition:           3,
		LastProcessedOffset: 12500,
		FencingToken:        1,
		UpdatedAt:           fixedTestTime,
	}

	runValidationTests(t, "", validInbox, (*domain.KafkaConsumerInbox).Validate, []validationCase[domain.KafkaConsumerInbox]{
		{name: "valid"},
		{name: "invalid_fencing_token", mutate: func(i *domain.KafkaConsumerInbox) { i.FencingToken = 0 }, wantErr: domain.ErrInvalidFencingToken},
		{name: "negative_partition", mutate: func(i *domain.KafkaConsumerInbox) { i.Partition = -1 }, wantErr: domain.ErrNegativePartition},
	})
}

func TestWindowSeal_Validation(t *testing.T) {
	t.Parallel()

	validSeal := domain.WindowSeal{
		TenantID:        uuid.New(),
		WindowID:        "win-synth-001",
		MeterID:         "meter-synth-001",
		EventCount:      0,
		TotalMicrounits: 0,
		SealSHA256:      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		SealedBy:        "closer-synth-001",
		ClosedAt:        fixedTestTime,
	}

	runValidationTests(t, "", validSeal, (*domain.WindowSeal).Validate, []validationCase[domain.WindowSeal]{
		{name: "valid"},
		{name: "nil_tenant_id", mutate: func(s *domain.WindowSeal) { s.TenantID = uuid.Nil() }, wantErr: domain.ErrInvalidTenantID},
		{name: "empty_window_id", mutate: func(s *domain.WindowSeal) { s.WindowID = "  " }, wantErr: domain.ErrEmptyWindowID},
		{name: "empty_meter_id", mutate: func(s *domain.WindowSeal) { s.MeterID = "  " }, wantErr: domain.ErrEmptyMeterID},
		{name: "empty_sealed_by", mutate: func(s *domain.WindowSeal) { s.SealedBy = "  " }, wantErr: domain.ErrEmptySealedBy},
		{name: "negative_event_count", mutate: func(s *domain.WindowSeal) { s.EventCount = -1 }, wantErr: domain.ErrNegativeEventCount},
		{name: "negative_total_microunits", mutate: func(s *domain.WindowSeal) { s.TotalMicrounits = -1 }, wantErr: domain.ErrNegativeTotalAmount},
		{name: "invalid_seal_sha256", mutate: func(s *domain.WindowSeal) { s.SealSHA256 = "short" }, wantErr: domain.ErrInvalidPayloadChecksum},
	})
}

func TestJSONSerialization_Roundtrip(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	t0 := time.Date(2026, 11, 14, 12, 0, 0, 0, time.UTC)

	t.Run("usage_event", func(t *testing.T) {
		t.Parallel()
		assertJSONRoundtrip(t, new(domain.UsageEvent{
			TenantID:       tenantID,
			EventID:        "evt-synth-json-01",
			AccountID:      "acct-synth-json",
			MeterID:        "meter-synth-json",
			Amount:         999999,
			IdempotencyKey: "idem-synth-json-01",
			EventTime:      t0,
			ArrivalTime:    t0.Add(time.Second),
			TargetWindowID: "win-synth-01",
			TraceContext:   "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01",
			Status:         domain.UsageEventStatusAccepted,
			Metadata:       `{"fixture_class":"class-01"}`,
			CreatedAt:      t0.Add(2 * time.Second),
		}), func(got, want *domain.UsageEvent) {
			if got.EventID != want.EventID || got.Amount != want.Amount || got.TenantID != want.TenantID {
				t.Errorf("roundtrip mismatch: got %+v, want %+v", got, want)
			}
		})
	})

	t.Run("tenant", func(t *testing.T) {
		t.Parallel()
		assertJSONRoundtrip(t, new(domain.Tenant{
			TenantID:  tenantID,
			Name:      "tenant-fixture-001",
			Status:    domain.TenantStatusActive,
			CreatedAt: t0,
			UpdatedAt: t0,
		}), func(got, want *domain.Tenant) {
			if got.TenantID != want.TenantID || got.Name != want.Name || got.Status != want.Status {
				t.Errorf("roundtrip mismatch: got %+v, want %+v", got, want)
			}
		})
	})
}

func TestConcurrentTransitions_NoRace(t *testing.T) {
	t.Parallel()

	const goroutines = 50
	var wg sync.WaitGroup

	for i := range goroutines {
		wg.Go(func() {
			w := domain.BillingWindow{
				Status: domain.WindowStateInit,
			}
			if !w.CanTransitionTo(domain.WindowStateOpen) {
				t.Errorf("goroutine %d: expected CanTransitionTo(OPEN) to be true", i)
			}
			if w.CanTransitionTo(domain.WindowStateClosed) {
				t.Errorf("goroutine %d: expected CanTransitionTo(CLOSED) to be false", i)
			}
		})
	}

	wg.Wait()
}

func TestStructAlignment_LinuxAmd64(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name             string
		actual, expected uintptr
	}{
		{"Tenant", unsafe.Sizeof(domain.Tenant{}), 96},
		{"Account", unsafe.Sizeof(domain.Account{}), 152},
		{"Meter", unsafe.Sizeof(domain.Meter{}), 120},
		{"QuotaBalance", unsafe.Sizeof(domain.QuotaBalance{}), 104},
		{"Reservation", unsafe.Sizeof(domain.Reservation{}), 144},
		{"UsageEvent", unsafe.Sizeof(domain.UsageEvent{}), 232},
		{"BillingWindow", unsafe.Sizeof(domain.BillingWindow{}), 176},
		{"WindowSnapshot", unsafe.Sizeof(domain.WindowSnapshot{}), 176},
		{"LateAdjustment", unsafe.Sizeof(domain.LateAdjustment{}), 176},
		{"KafkaConsumerInbox", unsafe.Sizeof(domain.KafkaConsumerInbox{}), 80},
		{"AdmissionResult", unsafe.Sizeof(domain.AdmissionResult{}), 56},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if tc.actual != tc.expected {
				t.Errorf("struct %s has size %d, expected %d", tc.name, tc.actual, tc.expected)
			}
		})
	}
}

func TestValidation_ErrorPrecedence(t *testing.T) {
	t.Parallel()

	t.Run("UsageEvent checks amount before idempotency key", func(t *testing.T) {
		t.Parallel()
		evt := domain.UsageEvent{
			TenantID:       uuid.New(),
			EventID:        "evt_1",
			AccountID:      "acc_1",
			MeterID:        "m_1",
			Amount:         0,
			IdempotencyKey: "",
			Status:         domain.UsageEventStatus("BAD"),
		}
		if err := evt.Validate(); !errors.Is(err, domain.ErrNonPositiveAmount) {
			t.Fatalf("expected ErrNonPositiveAmount, got %v", err)
		}
	})

	t.Run("LateAdjustment checks AdjustmentID before TenantID and SourceEventID before AccountID", func(t *testing.T) {
		t.Parallel()
		adj := domain.LateAdjustment{
			AdjustmentID: uuid.Nil(),
			TenantID:     uuid.Nil(),
		}
		if err := adj.Validate(); !errors.Is(err, domain.ErrInvalidAdjustmentID) {
			t.Fatalf("expected ErrInvalidAdjustmentID, got %v", err)
		}
		adj.AdjustmentID = uuid.New()
		if err := adj.Validate(); !errors.Is(err, domain.ErrInvalidTenantID) {
			t.Fatalf("expected ErrInvalidTenantID, got %v", err)
		}
		adj.TenantID = uuid.New()
		if err := adj.Validate(); !errors.Is(err, domain.ErrEmptyEventID) {
			t.Fatalf("expected ErrEmptyEventID, got %v", err)
		}
	})
}
