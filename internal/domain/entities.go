package domain

import (
	"fmt"
	"slices"
	"time"
	"uuid"
)

type TenantStatus string

const (
	TenantStatusActive     TenantStatus = "ACTIVE"
	TenantStatusSuspended  TenantStatus = "SUSPENDED"
	TenantStatusTerminated TenantStatus = "TERMINATED"
)

var validTenantTransitions = map[TenantStatus][]TenantStatus{
	TenantStatusActive:     {TenantStatusSuspended, TenantStatusTerminated},
	TenantStatusSuspended:  {TenantStatusActive, TenantStatusTerminated},
	TenantStatusTerminated: {},
}

func (s TenantStatus) CanTransitionTo(target TenantStatus) bool {
	return slices.Contains(validTenantTransitions[s], target)
}

type AccountStatus string

const (
	AccountStatusActive     AccountStatus = "ACTIVE"
	AccountStatusSuspended  AccountStatus = "SUSPENDED"
	AccountStatusTerminated AccountStatus = "TERMINATED"
)

var validAccountTransitions = map[AccountStatus][]AccountStatus{
	AccountStatusActive:     {AccountStatusSuspended, AccountStatusTerminated},
	AccountStatusSuspended:  {AccountStatusActive, AccountStatusTerminated},
	AccountStatusTerminated: {},
}

func (s AccountStatus) CanTransitionTo(target AccountStatus) bool {
	return slices.Contains(validAccountTransitions[s], target)
}

type ResetFrequency string

const (
	ResetFrequencyNone          ResetFrequency = "NONE"
	ResetFrequencyHourly        ResetFrequency = "HOURLY"
	ResetFrequencyDaily         ResetFrequency = "DAILY"
	ResetFrequencyWeekly        ResetFrequency = "WEEKLY"
	ResetFrequencyMonthly       ResetFrequency = "MONTHLY"
	ResetFrequencyWindowAligned ResetFrequency = "WINDOW_ALIGNED"
)

type ReservationStatus string

const (
	ReservationStatusCommitted ReservationStatus = "COMMITTED"
	ReservationStatusSettled   ReservationStatus = "SETTLED"
)

type UsageEventStatus string

const (
	UsageEventStatusAccepted   UsageEventStatus = "ACCEPTED"
	UsageEventStatusSuppressed UsageEventStatus = "SUPPRESSED"
	UsageEventStatusRejected   UsageEventStatus = "REJECTED"
)

type WindowState string

const (
	WindowStateInit         WindowState = "INIT"
	WindowStateOpen         WindowState = "OPEN"
	WindowStatePendingClose WindowState = "PENDING_CLOSE"
	WindowStateClosed       WindowState = "CLOSED"
	WindowStateArchived     WindowState = "ARCHIVED"
)

var validWindowTransitions = map[WindowState][]WindowState{
	WindowStateInit:         {WindowStateOpen},
	WindowStateOpen:         {WindowStatePendingClose},
	WindowStatePendingClose: {WindowStateClosed},
	WindowStateClosed:       {WindowStateArchived},
	WindowStateArchived:     {},
}

func (w WindowState) CanTransitionTo(target WindowState) bool {
	return slices.Contains(validWindowTransitions[w], target)
}

type AdjustmentReason string

const (
	AdjustmentReasonLateArrival        AdjustmentReason = "LATE_ARRIVAL"
	AdjustmentReasonDisputeRemission   AdjustmentReason = "DISPUTE_REMISSION"
	AdjustmentReasonMeterRecalculation AdjustmentReason = "METER_RECALCULATION"
)

type Tenant struct {
	CreatedAt time.Time    `db:"created_at" json:"created_at"`
	UpdatedAt time.Time    `db:"updated_at" json:"updated_at"`
	Name      string       `db:"name" json:"name"`
	Status    TenantStatus `db:"status" json:"status"`
	TenantID  uuid.UUID    `db:"tenant_id" json:"tenant_id"`
}

func (t *Tenant) Validate() error {
	if err := validateUUIDs(uuidField{id: t.TenantID, err: ErrInvalidTenantID}); err != nil {
		return err
	}
	if err := validateNonBlank(textField{val: t.Name, err: ErrEmptyName}); err != nil {
		return err
	}
	switch t.Status {
	case TenantStatusActive, TenantStatusSuspended, TenantStatusTerminated:
	default:
		return ErrInvalidStatus
	}
	return nil
}

func (t *Tenant) TransitionTo(target TenantStatus) error {
	if !t.Status.CanTransitionTo(target) {
		return fmt.Errorf("%w: cannot transition tenant from %s to %s", ErrInvalidStateTransition, t.Status, target)
	}
	t.Status = target
	t.UpdatedAt = time.Now().UTC()
	return nil
}

type Account struct {
	CreatedAt      time.Time     `db:"created_at" json:"created_at"`
	UpdatedAt      time.Time     `db:"updated_at" json:"updated_at"`
	AccountID      string        `db:"account_id" json:"account_id"`
	Name           string        `db:"name" json:"name"`
	Status         AccountStatus `db:"status" json:"status"`
	Currency       string        `db:"currency" json:"currency"`
	Metadata       string        `db:"metadata" json:"metadata"`
	AdmissionEpoch int64         `db:"admission_epoch" json:"admission_epoch"`
	TenantID       uuid.UUID     `db:"tenant_id" json:"tenant_id"`
}

func (a *Account) Validate() error {
	if err := validateUUIDs(uuidField{id: a.TenantID, err: ErrInvalidTenantID}); err != nil {
		return err
	}
	if err := validateNonBlank(
		textField{val: a.AccountID, err: ErrEmptyAccountID},
		textField{val: a.Name, err: ErrEmptyName},
	); err != nil {
		return err
	}
	switch a.Status {
	case AccountStatusActive, AccountStatusSuspended, AccountStatusTerminated:
	default:
		return ErrInvalidStatus
	}
	if len(a.Currency) != isoCurrencyLen {
		return ErrInvalidCurrency
	}
	if a.AdmissionEpoch <= 0 {
		return ErrInvalidAdmissionEpoch
	}
	return nil
}

func (a *Account) TransitionTo(target AccountStatus) error {
	if !a.Status.CanTransitionTo(target) {
		return fmt.Errorf("%w: cannot transition account from %s to %s", ErrInvalidStateTransition, a.Status, target)
	}
	a.Status = target
	a.UpdatedAt = time.Now().UTC()
	return nil
}

type Meter struct {
	CreatedAt      time.Time      `db:"created_at" json:"created_at"`
	MeterID        string         `db:"meter_id" json:"meter_id"`
	Name           string         `db:"name" json:"name"`
	Unit           string         `db:"unit" json:"unit"`
	ResetFrequency ResetFrequency `db:"reset_frequency" json:"reset_frequency"`
	OverageLimit   int64          `db:"overage_limit" json:"overage_limit"`
	TenantID       uuid.UUID      `db:"tenant_id" json:"tenant_id"`
	AllowOverage   bool           `db:"allow_overage" json:"allow_overage"`
}

func (m *Meter) Validate() error {
	if err := validateUUIDs(uuidField{id: m.TenantID, err: ErrInvalidTenantID}); err != nil {
		return err
	}
	if err := validateNonBlank(
		textField{val: m.MeterID, err: ErrEmptyMeterID},
		textField{val: m.Unit, err: ErrEmptyUnit},
	); err != nil {
		return err
	}
	switch m.ResetFrequency {
	case ResetFrequencyNone, ResetFrequencyHourly, ResetFrequencyDaily, ResetFrequencyWeekly, ResetFrequencyMonthly, ResetFrequencyWindowAligned:
	default:
		return ErrInvalidResetFreq
	}
	if m.OverageLimit > 0 {
		return ErrInvalidOverageLimit
	}
	return nil
}

type QuotaBalance struct {
	LastReconciledAt time.Time `db:"updated_at" json:"updated_at"`
	AccountID        string    `db:"account_id" json:"account_id"`
	MeterID          string    `db:"meter_id" json:"meter_id"`
	AllocatedAmount  int64     `db:"allocated_amount" json:"allocated_amount"`
	ConsumedAmount   int64     `db:"consumed_amount" json:"consumed_amount"`
	RemainingAmount  int64     `db:"remaining_amount" json:"remaining_amount"`
	Version          int64     `db:"version" json:"version"`
	TenantID         uuid.UUID `db:"tenant_id" json:"tenant_id"`
}

func (qb *QuotaBalance) Validate() error {
	if err := validateUUIDs(uuidField{id: qb.TenantID, err: ErrInvalidTenantID}); err != nil {
		return err
	}
	if err := validateNonBlank(
		textField{val: qb.AccountID, err: ErrEmptyAccountID},
		textField{val: qb.MeterID, err: ErrEmptyMeterID},
	); err != nil {
		return err
	}
	if qb.AllocatedAmount < 0 {
		return ErrNegativeAllocation
	}
	if qb.ConsumedAmount < 0 {
		return ErrNegativeConsumed
	}
	return nil
}

type Reservation struct {
	ExpiresAt      time.Time         `db:"expires_at" json:"expires_at"`
	CreatedAt      time.Time         `db:"created_at" json:"created_at"`
	SettledAt      *time.Time        `db:"settled_at" json:"settled_at,omitempty"`
	ReservationID  string            `db:"reservation_id" json:"reservation_id"`
	AccountID      string            `db:"account_id" json:"account_id"`
	MeterID        string            `db:"meter_id" json:"meter_id"`
	Status         ReservationStatus `db:"status" json:"status"`
	ReservedAmount int64             `db:"reserved_amount" json:"reserved_amount"`
	TenantID       uuid.UUID         `db:"tenant_id" json:"tenant_id"`
}

type UsageEvent struct {
	EventTime      time.Time        `db:"event_time" json:"event_time"`
	ArrivalTime    time.Time        `db:"arrival_time" json:"arrival_time"`
	CreatedAt      time.Time        `db:"created_at" json:"created_at"`
	EventID        string           `db:"event_id" json:"event_id"`
	AccountID      string           `db:"account_id" json:"account_id"`
	MeterID        string           `db:"meter_id" json:"meter_id"`
	IdempotencyKey string           `db:"idempotency_key" json:"idempotency_key"`
	TargetWindowID string           `db:"target_window_id" json:"target_window_id"`
	TraceContext   string           `db:"trace_context" json:"trace_context"`
	Status         UsageEventStatus `db:"status" json:"status"`
	Metadata       string           `db:"metadata" json:"metadata"`
	Amount         int64            `db:"amount" json:"amount"`
	TenantID       uuid.UUID        `db:"tenant_id" json:"tenant_id"`
	Degraded       bool             `db:"degraded" json:"degraded,omitempty"`
}

func (e *UsageEvent) Validate() error {
	if err := validateUUIDs(uuidField{id: e.TenantID, err: ErrInvalidTenantID}); err != nil {
		return err
	}
	if err := validateNonBlank(
		textField{val: e.EventID, err: ErrEmptyEventID},
		textField{val: e.AccountID, err: ErrEmptyAccountID},
		textField{val: e.MeterID, err: ErrEmptyMeterID},
	); err != nil {
		return err
	}
	if e.Amount <= 0 {
		return ErrNonPositiveAmount
	}
	if err := ValidateIdempotencyKey(e.IdempotencyKey); err != nil {
		return err
	}
	switch e.Status {
	case UsageEventStatusAccepted, UsageEventStatusSuppressed, UsageEventStatusRejected:
	default:
		return ErrInvalidStatus
	}
	return nil
}

type BillingWindow struct {
	StartTime          time.Time   `db:"start_time" json:"start_time"`
	EndTime            time.Time   `db:"end_time" json:"end_time"`
	WatermarkTime      time.Time   `db:"watermark_time" json:"watermark_time"`
	CreatedAt          time.Time   `db:"created_at" json:"created_at"`
	ClosedAt           *time.Time  `db:"closed_at" json:"closed_at,omitempty"`
	WindowID           string      `db:"window_id" json:"window_id"`
	MeterID            string      `db:"meter_id" json:"meter_id"`
	Status             WindowState `db:"status" json:"status"`
	GracePeriodSeconds int32       `db:"grace_period_seconds" json:"grace_period_seconds"`
	TenantID           uuid.UUID   `db:"tenant_id" json:"tenant_id"`
}

func (w *BillingWindow) Validate() error {
	if err := validateUUIDs(uuidField{id: w.TenantID, err: ErrInvalidTenantID}); err != nil {
		return err
	}
	if err := validateNonBlank(
		textField{val: w.WindowID, err: ErrEmptyWindowID},
		textField{val: w.MeterID, err: ErrEmptyMeterID},
	); err != nil {
		return err
	}
	switch w.Status {
	case WindowStateInit, WindowStateOpen, WindowStatePendingClose, WindowStateClosed, WindowStateArchived:
	default:
		return ErrInvalidStatus
	}
	return validateRules(
		checkRule{err: ErrInvalidWindowBounds, bad: !w.EndTime.After(w.StartTime)},
		checkRule{err: ErrInvalidWatermark, bad: w.WatermarkTime.Before(w.EndTime)},
		checkRule{err: ErrNegativeGracePeriod, bad: w.GracePeriodSeconds < 0},
	)
}

func (w *BillingWindow) CanTransitionTo(target WindowState) bool {
	return w.Status.CanTransitionTo(target)
}

func (w *BillingWindow) TransitionTo(target WindowState) error {
	if !w.Status.CanTransitionTo(target) {
		return fmt.Errorf("%w: cannot transition billing window from %s to %s", ErrInvalidStateTransition, w.Status, target)
	}
	w.Status = target
	if target == WindowStateClosed {
		w.ClosedAt = new(time.Now().UTC())
	}
	return nil
}

type WindowSnapshot struct {
	ClosedAt        time.Time `db:"closed_at" json:"closed_at"`
	CreatedAt       time.Time `db:"created_at" json:"created_at"`
	WindowID        string    `db:"window_id" json:"window_id"`
	AccountID       string    `db:"account_id" json:"account_id"`
	MeterID         string    `db:"meter_id" json:"meter_id"`
	PayloadChecksum string    `db:"payload_checksum" json:"payload_checksum"`
	ClosedBy        string    `db:"closed_by" json:"closed_by"`
	TotalAmount     int64     `db:"total_amount" json:"total_amount"`
	EventCount      int64     `db:"event_count" json:"event_count"`
	SnapshotID      uuid.UUID `db:"snapshot_id" json:"snapshot_id"`
	TenantID        uuid.UUID `db:"tenant_id" json:"tenant_id"`
}

func (s *WindowSnapshot) Validate() error {
	if err := validateUUIDs(
		uuidField{id: s.SnapshotID, err: ErrInvalidSnapshotID},
		uuidField{id: s.TenantID, err: ErrInvalidTenantID},
	); err != nil {
		return err
	}
	if err := validateNonBlank(
		textField{val: s.WindowID, err: ErrEmptyWindowID},
		textField{val: s.AccountID, err: ErrEmptyAccountID},
		textField{val: s.MeterID, err: ErrEmptyMeterID},
	); err != nil {
		return err
	}
	return validateWindowDigestTotals(s.TotalAmount, s.EventCount, s.PayloadChecksum)
}

type LateAdjustment struct {
	CreatedAt         time.Time        `db:"created_at" json:"created_at"`
	SourceEventID     string           `db:"source_event_id" json:"source_event_id"`
	ClosedWindowID    string           `db:"closed_window_id" json:"closed_window_id"`
	EffectiveWindowID string           `db:"effective_window_id" json:"effective_window_id"`
	AccountID         string           `db:"account_id" json:"account_id"`
	MeterID           string           `db:"meter_id" json:"meter_id"`
	Reason            AdjustmentReason `db:"reason" json:"reason"`
	Metadata          string           `db:"metadata" json:"metadata"`
	Amount            int64            `db:"amount" json:"amount"`
	AdjustmentID      uuid.UUID        `db:"adjustment_id" json:"adjustment_id"`
	TenantID          uuid.UUID        `db:"tenant_id" json:"tenant_id"`
}

func (a *LateAdjustment) Validate() error {
	if err := validateUUIDs(
		uuidField{id: a.AdjustmentID, err: ErrInvalidAdjustmentID},
		uuidField{id: a.TenantID, err: ErrInvalidTenantID},
	); err != nil {
		return err
	}
	if err := validateNonBlank(
		textField{val: a.SourceEventID, err: ErrEmptyEventID},
		textField{val: a.ClosedWindowID, err: ErrEmptyClosedWindowID},
		textField{val: a.EffectiveWindowID, err: ErrEmptyEffectiveWindowID},
		textField{val: a.AccountID, err: ErrEmptyAccountID},
		textField{val: a.MeterID, err: ErrEmptyMeterID},
	); err != nil {
		return err
	}
	if a.Amount == 0 {
		return ErrZeroAdjustmentAmount
	}
	switch a.Reason {
	case AdjustmentReasonLateArrival, AdjustmentReasonDisputeRemission, AdjustmentReasonMeterRecalculation:
	default:
		return ErrInvalidAdjustmentReason
	}
	return nil
}

type KafkaConsumerInbox struct {
	UpdatedAt           time.Time `db:"updated_at" json:"updated_at"`
	ConsumerGroup       string    `db:"consumer_group" json:"consumer_group"`
	Topic               string    `db:"topic" json:"topic"`
	LastProcessedOffset int64     `db:"last_processed_offset" json:"last_processed_offset"`
	FencingToken        int64     `db:"fencing_token" json:"fencing_token"`
	Partition           int       `db:"partition" json:"partition"`
}

func (k *KafkaConsumerInbox) Validate() error {
	if err := validateNonBlank(
		textField{val: k.ConsumerGroup, err: ErrEmptyConsumerGroup},
		textField{val: k.Topic, err: ErrEmptyTopic},
	); err != nil {
		return err
	}
	return validateRules(
		checkRule{err: ErrNegativePartition, bad: k.Partition < 0},
		checkRule{err: ErrNegativeLastProcessedOffset, bad: k.LastProcessedOffset < 0},
		checkRule{err: ErrInvalidFencingToken, bad: k.FencingToken < 1},
	)
}

type AdmissionResult struct {
	Reason       string `db:"reason" json:"reason"`
	EventID      string `db:"event_id" json:"event_id,omitempty"`
	Remaining    int64  `db:"remaining" json:"remaining"`
	CurrentEpoch int64  `db:"current_epoch" json:"current_epoch"`
	Admitted     bool   `db:"admitted" json:"admitted"`
	Degraded     bool   `db:"degraded" json:"degraded"`
	Replay       bool   `db:"replay" json:"replay,omitempty"`
}

type WindowSeal struct {
	ClosedAt        time.Time `db:"closed_at" json:"closed_at"`
	WindowID        string    `db:"window_id" json:"window_id"`
	MeterID         string    `db:"meter_id" json:"meter_id"`
	SealSHA256      string    `db:"seal_sha256" json:"seal_sha256"`
	SealedBy        string    `db:"sealed_by" json:"sealed_by"`
	EventCount      int64     `db:"event_count" json:"event_count"`
	TotalMicrounits int64     `db:"total_microunits" json:"total_microunits"`
	TenantID        uuid.UUID `db:"tenant_id" json:"tenant_id"`
}

func (s *WindowSeal) Validate() error {
	if err := validateUUIDs(uuidField{id: s.TenantID, err: ErrInvalidTenantID}); err != nil {
		return err
	}
	if err := validateNonBlank(
		textField{val: s.WindowID, err: ErrEmptyWindowID},
		textField{val: s.MeterID, err: ErrEmptyMeterID},
		textField{val: s.SealedBy, err: ErrEmptySealedBy},
	); err != nil {
		return err
	}
	return validateWindowDigestTotals(s.TotalMicrounits, s.EventCount, s.SealSHA256)
}

type InvalidationOutboxEntry struct {
	CreatedAt   time.Time `db:"created_at" json:"created_at"`
	AccountID   string    `db:"account_id" json:"account_id"`
	MeterID     string    `db:"meter_id" json:"meter_id"`
	Reason      string    `db:"reason" json:"reason"`
	TargetEpoch int64     `db:"target_epoch" json:"target_epoch"`
	Attempts    int32     `db:"attempts" json:"attempts"`
	OutboxID    uuid.UUID `db:"outbox_id" json:"outbox_id"`
	TenantID    uuid.UUID `db:"tenant_id" json:"tenant_id"`
}

type IdempotencyState struct {
	EventID            string    `db:"event_id" json:"event_id"`
	AccountID          string    `db:"account_id" json:"account_id"`
	MeterID            string    `db:"meter_id" json:"meter_id"`
	RequestFingerprint string    `db:"request_fingerprint" json:"request_fingerprint"`
	Amount             int64     `db:"amount" json:"amount"`
	Remaining          int64     `db:"remaining" json:"remaining"`
	CurrentEpoch       int64     `db:"current_epoch" json:"current_epoch"`
	TenantID           uuid.UUID `db:"tenant_id" json:"tenant_id"`
	WALPersisted       bool      `db:"wal_persisted" json:"wal_persisted"`
	HasCommittedRes    bool      `db:"has_committed_res" json:"has_committed_res"`
}
