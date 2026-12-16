package grpcservice

import (
	"cmp"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"maps"
	"strconv"
	"strings"
	"sync"
	"time"
	"uuid"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

const (
	DefaultIdemKeyTTL          = 24 * time.Hour
	DefaultMaxStreamBatchSize  = 1000
	DefaultSingleflightTimeout = 15 * time.Second

	defaultClaimLeaseTTL      = 30 * time.Second
	defaultRefundTimeout      = 5 * time.Second
	ingestTracerName          = "lateledger.grpc.ingest"
	uuidStringLen             = 36
	decimalBase               = 10
	flightKeyDelimiter        = byte(0)
	flightKeyDelimiterLen     = 1
	idempotencyStateFinalized = "FINALIZED"

	spanAttrTenantID           = "tenant_id"
	spanAttrAccountID          = "account_id"
	spanAttrMeterID            = "meter_id"
	spanAttrDeltaMicro         = "delta_micro"
	spanAttrIdempotencyReplay  = "idempotency_replay"
	spanAttrSingleflightShared = "singleflight_shared"

	errMsgNilRequest           = "request must not be nil"
	errMsgInvalidTenantID      = "invalid tenant_id: must be a valid non-nil UUID"
	errMsgInvalidAccountID     = "account_id must be 1..64 characters of [A-Za-z0-9._-]"
	errMsgInvalidMeterID       = "meter_id must be 1..64 characters of [A-Za-z0-9._-]"
	errMsgNonPositiveDelta     = "delta_micro must be strictly positive (> 0)"
	errMsgEventTimeInvalid     = "event_time is mandatory and must be a valid timestamp"
	errMsgAccountMeterNotFound = "account or meter not found"
	errMsgInvalidAdmission     = "invalid admission parameters"
	errMsgAdmissionUnavailable = "admission service unavailable"
	errMsgStreamDeadline       = "stream deadline exceeded"
	errMsgStreamCanceled       = "stream receive canceled"
	errMsgStreamRecvFailed     = "stream receive failed"
	errMsgKafkaWriteFailed     = "failed to durably record event in kafka"
	errMsgInvalidStreamItem    = "invalid argument payload"
	errMsgUnexpectedSFType     = "unexpected response type from singleflight"
	errMsgDuplicateInProgress  = "duplicate request with same idempotency_key is currently in progress"
	errMsgIdempotencyConflict  = "idempotency_key already used with different request parameters"
	quotaExceededMsgPrefix     = "quota exceeded: "
)

var errMsgInvalidIdempotencyKey = "idempotency_key must be 1.." + strconv.Itoa(domain.MaxIdempotencyKeyLength) + " characters of [A-Za-z0-9._-]"

type IdempotencyStatus uint8

const (
	IdempotencyClaimed IdempotencyStatus = iota + 1
	IdempotencyInProgress
	IdempotencyFinalized
	IdempotencyConflict
)

type IdempotencyRecord struct {
	State, Fingerprint, Nonce, EventID string
	Remaining, Epoch                   int64
	Degraded, WALPersisted             bool
}

type IdempotencyClaim struct {
	Record   IdempotencyRecord
	Status   IdempotencyStatus
	Degraded bool
}

type QuotaAdmitter interface {
	AdmitEvent(ctx context.Context, tenantID uuid.UUID, accountID, meterID string, deltaMicro int64) (*domain.AdmissionResult, error)
	RefundQuota(ctx context.Context, tenantID uuid.UUID, accountID, meterID string, deltaMicro int64, degraded bool) error
}

type IdempotencyCoordinator interface {
	ClaimIdempotency(ctx context.Context, tenantID uuid.UUID, accountID, meterID, idempotencyKey, fingerprint string, ttl time.Duration) (*IdempotencyClaim, error)
	FinalizeIdempotency(ctx context.Context, tenantID uuid.UUID, idempotencyKey, nonce string, rec IdempotencyRecord, ttl time.Duration) error
	ReleaseIdempotency(ctx context.Context, tenantID uuid.UUID, idempotencyKey, nonce string) error
	LookupDurableReplay(ctx context.Context, tenantID uuid.UUID, accountID, meterID, idempotencyKey, fingerprint string) (*domain.AdmissionResult, error)
}

type UsageEventProducer interface {
	ProduceUsageEvent(ctx context.Context, event *domain.UsageEvent) error
}

type ActiveWindowReader interface {
	GetActiveWindow(ctx context.Context, tenantID uuid.UUID, meterID string, eventTime time.Time) (*domain.BillingWindow, error)
}

type IdempotencyReplayLookup interface {
	LookupIdempotencyReplay(ctx context.Context, tenantID uuid.UUID, accountID, meterID, idempotencyKey string) (*domain.AdmissionResult, error)
}

type HandlerConfig struct {
	IdemKeyTTL, SingleflightTimeout time.Duration
	MaxStreamBatch                  int
}

func DefaultHandlerConfig() HandlerConfig {
	return HandlerConfig{
		IdemKeyTTL:          DefaultIdemKeyTTL,
		SingleflightTimeout: DefaultSingleflightTimeout,
		MaxStreamBatch:      DefaultMaxStreamBatchSize,
	}
}

type IngestHandler struct {
	ingestv1.UnimplementedIngestServiceServer
	admission                          QuotaAdmitter
	producer                           UsageEventProducer
	repo                               ActiveWindowReader
	idem                               IdempotencyCoordinator
	tracer                             trace.Tracer
	sf                                 singleflight.Group
	logger                             *zap.Logger
	metrics                            *telemetry.Metrics
	beforeSingleflight, onRequestEnter func()
	inflightWG                         sync.WaitGroup
	idemKeyTTL, singleflightTimeout    time.Duration
	maxStreamBatch                     int64
}

func (h *IngestHandler) SetMetrics(m *telemetry.Metrics) {
	h.metrics = m
}

func (h *IngestHandler) SetMaxStreamBatch(maxBatch int) {
	if maxBatch <= 0 {
		h.maxStreamBatch = DefaultMaxStreamBatchSize
	} else {
		h.maxStreamBatch = int64(maxBatch)
	}
}

func (h *IngestHandler) SetOnRequestEnter(fn func()) {
	h.onRequestEnter = fn
}

func (h *IngestHandler) Drain(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		h.inflightWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func NewIngestHandler(
	adm QuotaAdmitter,
	prod UsageEventProducer,
	repo ActiveWindowReader,
	idem IdempotencyCoordinator,
	logger *zap.Logger,
) *IngestHandler {
	return NewIngestHandlerWithConfig(adm, prod, repo, idem, logger, DefaultHandlerConfig())
}

func NewIngestHandlerWithConfig(
	adm QuotaAdmitter,
	prod UsageEventProducer,
	repo ActiveWindowReader,
	idem IdempotencyCoordinator,
	logger *zap.Logger,
	cfg HandlerConfig,
) *IngestHandler {
	if logger == nil {
		logger = zap.NewNop()
	}
	idemTTL := cfg.IdemKeyTTL
	sfTimeout := cfg.SingleflightTimeout
	for _, d := range [...]struct {
		dst      *time.Duration
		fallback time.Duration
	}{
		{dst: &idemTTL, fallback: DefaultIdemKeyTTL},
		{dst: &sfTimeout, fallback: DefaultSingleflightTimeout},
	} {
		if *d.dst <= 0 {
			*d.dst = d.fallback
		}
	}
	maxBatch := cfg.MaxStreamBatch
	if maxBatch <= 0 {
		maxBatch = DefaultMaxStreamBatchSize
	}

	return new(IngestHandler{
		admission:           adm,
		producer:            prod,
		repo:                repo,
		idem:                idem,
		logger:              logger,
		tracer:              otel.Tracer(ingestTracerName),
		idemKeyTTL:          idemTTL,
		singleflightTimeout: sfTimeout,
		maxStreamBatch:      int64(maxBatch),
	})
}

func mapAdmissionError(admErr error) error {
	if admErr == nil {
		return nil
	}
	if _, ok := status.FromError(admErr); ok {
		return admErr
	}
	if dErr, ok := errors.AsType[*domain.Error](admErr); ok && dErr != nil {
		return ToGRPCStatus(dErr)
	}
	if errors.Is(admErr, domain.ErrInvalidTenantID) ||
		errors.Is(admErr, domain.ErrEmptyAccountID) ||
		errors.Is(admErr, domain.ErrEmptyMeterID) ||
		errors.Is(admErr, domain.ErrInvalidIdentifier) ||
		errors.Is(admErr, domain.ErrEmptyIdempotencyKey) ||
		errors.Is(admErr, domain.ErrIdempotencyKeyTooLong) {
		return ToGRPCStatus(domain.WrapError(domain.CodeValidation, errMsgInvalidAdmission, admErr))
	}
	if errors.Is(admErr, context.DeadlineExceeded) || errors.Is(admErr, context.Canceled) {
		return ToGRPCStatus(admErr)
	}
	return ToGRPCStatus(domain.WrapError(domain.CodeUnavailable, errMsgAdmissionUnavailable, admErr))
}

func sanitizeStreamRecvError(rErr error) error {
	if st, ok := status.FromError(rErr); ok {
		code := st.Code()
		if code == codes.DeadlineExceeded {
			return status.Error(codes.DeadlineExceeded, errMsgStreamDeadline)
		}
		if code == codes.Canceled {
			return status.Error(codes.Canceled, errMsgStreamCanceled)
		}
		return status.Error(code, errMsgStreamRecvFailed)
	}
	if errors.Is(rErr, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, errMsgStreamDeadline)
	}
	if errors.Is(rErr, context.Canceled) {
		return status.Error(codes.Canceled, errMsgStreamCanceled)
	}
	return status.Error(codes.Unavailable, errMsgStreamRecvFailed)
}

func (h *IngestHandler) recordIngestMetrics(method string, start time.Time, err error) {
	if h.metrics == nil {
		return
	}
	elapsed := time.Since(start)
	if err == nil {
		h.metrics.RecordIngestRequest(method, telemetry.GRPCStatusOK, telemetry.GRPCCodeOK, elapsed)
		return
	}
	code := status.Code(err)
	h.metrics.RecordIngestRequest(method, code.String(), strconv.Itoa(int(code)), elapsed)
}

func parseAndAuthorizeTenant(ctx context.Context, rawTenantID string) (uuid.UUID, error) {
	tenantID, err := uuid.Parse(rawTenantID)
	if err != nil || tenantID == uuid.Nil() {
		return uuid.Nil(), status.Error(codes.InvalidArgument, errMsgInvalidTenantID)
	}
	if authedTenant, hasAuth := AuthenticatedTenantFromContext(ctx); hasAuth && authedTenant != tenantID {
		return uuid.Nil(), ToGRPCStatus(domain.NewError(domain.CodeUnauthorizedTenant, errMsgUnauthorizedTenant))
	}
	return tenantID, nil
}

func encodeEventMetadata(dimensions, metadata map[string]string) string {
	if len(dimensions) == 0 && len(metadata) == 0 {
		return ""
	}
	merged := make(map[string]string, len(dimensions)+len(metadata))
	maps.Copy(merged, dimensions)
	maps.Copy(merged, metadata)
	raw, err := jsonv2.Marshal(merged, jsonv2.Deterministic(true))
	if err != nil {
		return ""
	}
	return string(raw)
}

type validatedIngestItem struct {
	eventTime   time.Time
	accountID   string
	meterID     string
	idemKey     string
	fingerprint string
	metadata    string
	deltaMicro  int64
	tenantID    uuid.UUID
}

func validateIngestFields(
	ctx context.Context,
	rawTenantID, accountID, meterID, idemKey string,
	deltaMicro, amount int64,
	eventTS *timestamppb.Timestamp,
	dimensions, metadata map[string]string,
	now time.Time,
) (validatedIngestItem, ingestv1.IngestStatus, error) {
	tenantID, err := parseAndAuthorizeTenant(ctx, rawTenantID)
	if err != nil {
		return validatedIngestItem{}, ingestv1.IngestStatus_INGEST_STATUS_REJECTED_INVALID_ARGUMENT, err
	}
	effectiveDelta := cmp.Or(deltaMicro, amount)
	for _, check := range [...]struct {
		msg string
		bad bool
	}{
		{bad: domain.ValidateIdentifier(accountID) != nil, msg: errMsgInvalidAccountID},
		{bad: domain.ValidateIdentifier(meterID) != nil, msg: errMsgInvalidMeterID},
		{bad: effectiveDelta <= 0, msg: errMsgNonPositiveDelta},
		{bad: domain.ValidateIdempotencyKey(idemKey) != nil, msg: errMsgInvalidIdempotencyKey},
		{bad: eventTS == nil || eventTS.CheckValid() != nil, msg: errMsgEventTimeInvalid},
	} {
		if check.bad {
			return validatedIngestItem{}, ingestv1.IngestStatus_INGEST_STATUS_REJECTED_INVALID_ARGUMENT, status.Error(codes.InvalidArgument, check.msg)
		}
	}

	eventTime := eventTS.AsTime().UTC()
	if skewErr := ValidateClockSkew(eventTime, now); skewErr != nil {
		return validatedIngestItem{}, ingestv1.IngestStatus_INGEST_STATUS_REJECTED_CLOCK_SKEW, skewErr
	}

	return validatedIngestItem{
		tenantID:    tenantID,
		accountID:   accountID,
		meterID:     meterID,
		idemKey:     idemKey,
		deltaMicro:  effectiveDelta,
		eventTime:   eventTime,
		fingerprint: domain.RequestFingerprint(accountID, meterID, effectiveDelta),
		metadata:    encodeEventMetadata(dimensions, metadata),
	}, ingestv1.IngestStatus_INGEST_STATUS_UNSPECIFIED, nil
}

type ingestOutcome struct {
	txID      string
	remaining int64
	epoch     int64
	replay    bool
}

func newAdmittedUsageResponse(out *ingestOutcome, serverTime time.Time) *ingestv1.IngestUsageResponse {
	return new(ingestv1.IngestUsageResponse{
		Status:         ingestv1.IngestStatus_INGEST_STATUS_ADMITTED,
		Admitted:       true,
		RemainingQuota: out.remaining,
		TransactionId:  out.txID,
		ServerTime:     timestamppb.New(serverTime),
		CurrentEpoch:   out.epoch,
	})
}

func newAdmittedStreamItem(idemKey string, out *ingestOutcome) *ingestv1.IngestItemResult {
	return new(ingestv1.IngestItemResult{
		IdempotencyKey: idemKey,
		Status:         ingestv1.IngestStatus_INGEST_STATUS_ADMITTED,
		Admitted:       true,
		RemainingQuota: out.remaining,
		TransactionId:  out.txID,
		CurrentEpoch:   out.epoch,
	})
}

func (h *IngestHandler) resolveActiveWindowID(ctx context.Context, tenantID uuid.UUID, meterID string, eventTime time.Time) string {
	if h.repo == nil {
		return ""
	}
	w, wErr := h.repo.GetActiveWindow(ctx, tenantID, meterID, eventTime)
	if wErr == nil && w != nil && w.Status != domain.WindowStateClosed && w.Status != domain.WindowStateArchived {
		return w.WindowID
	}
	return ""
}

func (h *IngestHandler) buildAcceptedUsageEvent(
	ctx context.Context,
	item validatedIngestItem,
	eventID string,
	now time.Time,
	traceparent string,
	degraded bool,
) *domain.UsageEvent {
	targetWindowID := h.resolveActiveWindowID(ctx, item.tenantID, item.meterID, item.eventTime)
	if eventID == "" {
		eventID = domain.DeterministicEventUUID(item.tenantID.String(), item.accountID, item.idemKey)
	}
	return new(domain.UsageEvent{
		TenantID:       item.tenantID,
		EventID:        eventID,
		AccountID:      item.accountID,
		MeterID:        item.meterID,
		Amount:         item.deltaMicro,
		IdempotencyKey: item.idemKey,
		EventTime:      item.eventTime,
		ArrivalTime:    now,
		TraceContext:   traceparent,
		TargetWindowID: targetWindowID,
		Status:         domain.UsageEventStatusAccepted,
		Metadata:       item.metadata,
		Degraded:       degraded,
		CreatedAt:      now,
	})
}

func (h *IngestHandler) lookupDurableReplay(
	ctx context.Context,
	item validatedIngestItem,
) (*domain.AdmissionResult, error) {
	if h.idem != nil {
		return h.idem.LookupDurableReplay(ctx, item.tenantID, item.accountID, item.meterID, item.idemKey, item.fingerprint)
	}
	if h.repo == nil {
		return nil, nil
	}
	lookup, ok := h.repo.(IdempotencyReplayLookup)
	if !ok {
		return nil, nil
	}
	res, err := lookup.LookupIdempotencyReplay(ctx, item.tenantID, item.accountID, item.meterID, item.idemKey)
	if err != nil {
		return nil, err
	}
	if res == nil || !res.Replay {
		return nil, nil
	}
	return res, nil
}

func (h *IngestHandler) releaseIdempotencyClaim(ctx context.Context, tenantID uuid.UUID, idemKey, nonce string) {
	if h.idem == nil || nonce == "" {
		return
	}
	if relErr := h.idem.ReleaseIdempotency(ctx, tenantID, idemKey, nonce); relErr != nil {
		telemetry.LoggerWithContext(ctx, h.logger).Warn("failed releasing idempotency claim", zap.Stringer("tenant_id", tenantID), zap.Error(relErr))
	}
}

func (h *IngestHandler) finalizeIdempotencyClaim(
	ctx context.Context,
	item validatedIngestItem,
	nonce, eventID string,
	remaining, epoch int64,
	degraded bool,
) {
	if h.idem == nil {
		return
	}
	err := h.idem.FinalizeIdempotency(ctx, item.tenantID, item.idemKey, nonce, IdempotencyRecord{
		State:        idempotencyStateFinalized,
		Fingerprint:  item.fingerprint,
		EventID:      eventID,
		Remaining:    remaining,
		Epoch:        epoch,
		Degraded:     degraded,
		WALPersisted: true,
	}, h.idemKeyTTL)
	if err != nil {
		telemetry.LoggerWithContext(ctx, h.logger).Warn("failed finalizing idempotency record", zap.Stringer("tenant_id", item.tenantID), zap.Error(err))
	}
}

func (h *IngestHandler) repairOrphanedWAL(
	ctx context.Context,
	item validatedIngestItem,
	nonce, txID string,
	remaining, epoch int64,
	degraded bool,
	traceparent string,
	now time.Time,
) (*ingestOutcome, error) {
	event := h.buildAcceptedUsageEvent(ctx, item, txID, now, traceparent, degraded)
	if prodErr := h.producer.ProduceUsageEvent(ctx, event); prodErr != nil {
		telemetry.LoggerWithContext(ctx, h.logger).Error("failed re-producing orphaned reservation to kafka wal",
			zap.Stringer("tenant_id", item.tenantID), zap.String("event_id", txID), zap.Error(prodErr))
		h.releaseIdempotencyClaim(ctx, item.tenantID, item.idemKey, nonce)
		return nil, status.Error(codes.Unavailable, errMsgKafkaWriteFailed)
	}
	h.finalizeIdempotencyClaim(ctx, item, nonce, txID, remaining, epoch, degraded)
	return new(ingestOutcome{
		txID:      txID,
		remaining: remaining,
		epoch:     epoch,
		replay:    true,
	}), nil
}

func (h *IngestHandler) handleFinalizedClaim(
	ctx context.Context,
	item validatedIngestItem,
	rec IdempotencyRecord,
	traceparent string,
	now time.Time,
) (*ingestOutcome, error) {
	if rec.Fingerprint != "" && rec.Fingerprint != item.fingerprint {
		return nil, ToGRPCStatus(domain.NewError(domain.CodeDuplicateEvent, errMsgIdempotencyConflict))
	}
	txID := rec.EventID
	if txID == "" {
		txID = domain.DeterministicEventUUID(item.tenantID.String(), item.accountID, item.idemKey)
	}
	if !rec.WALPersisted {
		return h.repairOrphanedWAL(ctx, item, rec.Nonce, txID, rec.Remaining, rec.Epoch, rec.Degraded, traceparent, now)
	}
	return new(ingestOutcome{
		txID:      txID,
		remaining: rec.Remaining,
		epoch:     rec.Epoch,
		replay:    true,
	}), nil
}

func (h *IngestHandler) processIngestItem(
	ctx context.Context,
	item validatedIngestItem,
	method, traceparent string,
	now time.Time,
) (*ingestOutcome, error) {
	var claimNonce string
	if h.idem != nil {
		claim, claimErr := h.idem.ClaimIdempotency(ctx, item.tenantID, item.accountID, item.meterID, item.idemKey, item.fingerprint, defaultClaimLeaseTTL)
		if claimErr != nil {
			telemetry.LoggerWithContext(ctx, h.logger).Error("idempotency claim failure", zap.Stringer("tenant_id", item.tenantID), zap.Error(claimErr))
			return nil, mapAdmissionError(claimErr)
		}
		if claim != nil {
			switch claim.Status {
			case IdempotencyConflict:
				return nil, ToGRPCStatus(domain.NewError(domain.CodeDuplicateEvent, errMsgIdempotencyConflict))
			case IdempotencyInProgress:
				return nil, status.Error(codes.Aborted, errMsgDuplicateInProgress)
			case IdempotencyFinalized:
				return h.handleFinalizedClaim(ctx, item, claim.Record, traceparent, now)
			case IdempotencyClaimed:
				claimNonce = claim.Record.Nonce
			}
		}
	}

	replayRes, replayErr := h.lookupDurableReplay(ctx, item)
	if replayErr != nil {
		h.releaseIdempotencyClaim(ctx, item.tenantID, item.idemKey, claimNonce)
		return nil, mapAdmissionError(replayErr)
	}
	if replayRes != nil && (replayRes.Replay || replayRes.Admitted) {
		txID := cmp.Or(replayRes.EventID, domain.DeterministicEventUUID(item.tenantID.String(), item.accountID, item.idemKey))
		if !replayRes.Replay {
			return h.repairOrphanedWAL(ctx, item, claimNonce, txID, replayRes.Remaining, replayRes.CurrentEpoch, replayRes.Degraded, traceparent, now)
		}
		h.finalizeIdempotencyClaim(ctx, item, claimNonce, txID, replayRes.Remaining, replayRes.CurrentEpoch, replayRes.Degraded)
		return new(ingestOutcome{
			txID:      txID,
			remaining: replayRes.Remaining,
			epoch:     replayRes.CurrentEpoch,
			replay:    true,
		}), nil
	}

	ctx = domain.WithIdempotencyKey(ctx, item.idemKey)
	admRes, admErr := h.admission.AdmitEvent(ctx, item.tenantID, item.accountID, item.meterID, item.deltaMicro)
	if admErr != nil {
		h.releaseIdempotencyClaim(ctx, item.tenantID, item.idemKey, claimNonce)
		telemetry.LoggerWithContext(ctx, h.logger).Error("admission engine failure", zap.Stringer("tenant_id", item.tenantID), zap.Error(admErr))
		return nil, mapAdmissionError(admErr)
	}

	if admRes.Replay {
		txID := cmp.Or(admRes.EventID, domain.DeterministicEventUUID(item.tenantID.String(), item.accountID, item.idemKey))
		h.finalizeIdempotencyClaim(ctx, item, claimNonce, txID, admRes.Remaining, admRes.CurrentEpoch, admRes.Degraded)
		return new(ingestOutcome{
			txID:      txID,
			remaining: admRes.Remaining,
			epoch:     admRes.CurrentEpoch,
			replay:    true,
		}), nil
	}

	if !admRes.Admitted {
		h.releaseIdempotencyClaim(ctx, item.tenantID, item.idemKey, claimNonce)
		reason := cmp.Or(admRes.Reason, domain.ReasonQuotaExceeded)
		h.metrics.RecordIngest429Rejection(reason)
		return nil, ToGRPCStatus(domain.NewError(domain.CodeQuotaExceeded, quotaExceededMsgPrefix+reason))
	}

	event := h.buildAcceptedUsageEvent(ctx, item, admRes.EventID, now, traceparent, admRes.Degraded)
	if prodErr := h.producer.ProduceUsageEvent(ctx, event); prodErr != nil {
		log := telemetry.LoggerWithContext(ctx, h.logger)
		log.Error("failed to append to kafka wal", zap.Stringer("tenant_id", item.tenantID), zap.String("event_id", event.EventID), zap.Error(prodErr))
		refundCtx, refundCancel := context.WithTimeout(context.WithoutCancel(ctx), defaultRefundTimeout)
		refundCtx = domain.WithIdempotencyKey(refundCtx, item.idemKey)
		refundErr := h.admission.RefundQuota(refundCtx, item.tenantID, item.accountID, item.meterID, item.deltaMicro, admRes.Degraded)
		h.releaseIdempotencyClaim(refundCtx, item.tenantID, item.idemKey, claimNonce)
		refundCancel()
		if refundErr != nil {
			log.Error("failed to refund quota after kafka produce failure", zap.Stringer("tenant_id", item.tenantID), zap.String("event_id", event.EventID), zap.Error(refundErr))
		}
		return nil, status.Error(codes.Unavailable, errMsgKafkaWriteFailed)
	}

	h.metrics.RecordAdmittedEvent(method)
	h.finalizeIdempotencyClaim(ctx, item, claimNonce, event.EventID, admRes.Remaining, admRes.CurrentEpoch, admRes.Degraded)

	return new(ingestOutcome{
		txID:      event.EventID,
		remaining: admRes.Remaining,
		epoch:     admRes.CurrentEpoch,
		replay:    false,
	}), nil
}

type singleflightOutcome struct {
	val    any
	err    error
	shared bool
}

func (h *IngestHandler) executeSingleflightItem(
	ctx context.Context,
	item validatedIngestItem,
	method, traceparent string,
	now time.Time,
) (*ingestOutcome, bool, error) {
	if h.beforeSingleflight != nil {
		h.beforeSingleflight()
	}

	flightKey := buildFlightKey(item.tenantID, item.idemKey)
	ch := make(chan singleflightOutcome, 1)
	h.inflightWG.Go(func() {
		defer func() {
			if r := recover(); r != nil {
				ch <- singleflightOutcome{err: recoverToStatus(ctx, h.logger, method, r)}
			}
		}()
		val, sfErr, shared := h.sf.Do(flightKey, func() (any, error) {
			execCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), h.singleflightTimeout)
			defer cancel()
			return h.processIngestItem(execCtx, item, method, traceparent, now)
		})
		ch <- singleflightOutcome{val: val, err: sfErr, shared: shared}
	})

	var res singleflightOutcome
	select {
	case <-ctx.Done():
		return nil, false, status.FromContextError(ctx.Err()).Err()
	case res = <-ch:
	}

	if res.err != nil {
		return nil, res.shared, res.err
	}
	out, ok := res.val.(*ingestOutcome)
	if !ok || out == nil {
		return nil, res.shared, status.Error(codes.Internal, errMsgUnexpectedSFType)
	}
	return out, res.shared, nil
}

func (h *IngestHandler) IngestUsage(ctx context.Context, req *ingestv1.IngestUsageRequest) (finalResp *ingestv1.IngestUsageResponse, err error) {
	start := time.Now()
	defer func() {
		h.recordIngestMetrics(telemetry.MethodIngestUsage, start, err)
	}()

	if h.onRequestEnter != nil {
		h.onRequestEnter()
	}

	now := time.Now().UTC()
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, errMsgNilRequest)
	}

	item, _, vErr := validateIngestFields(
		ctx,
		req.GetTenantId(),
		req.GetAccountId(),
		req.GetMeterId(),
		req.GetIdempotencyKey(),
		req.GetDeltaMicro(),
		req.GetAmount(),
		req.GetEventTime(),
		req.GetDimensions(),
		req.GetMetadata(),
		now,
	)
	if vErr != nil {
		return nil, vErr
	}

	ctx = telemetry.ExtractGRPCTraceContext(ctx)
	ctx, span := h.tracer.Start(ctx, telemetry.MethodIngestUsage, trace.WithSpanKind(trace.SpanKindServer))
	defer span.End()

	span.SetAttributes(
		attribute.String(spanAttrTenantID, item.tenantID.String()),
		attribute.String(spanAttrAccountID, item.accountID),
		attribute.String(spanAttrMeterID, item.meterID),
		attribute.Int64(spanAttrDeltaMicro, item.deltaMicro),
	)
	traceparent := telemetry.FormatTraceParent(span.SpanContext())

	out, shared, sfErr := h.executeSingleflightItem(ctx, item, telemetry.MethodIngestUsage, traceparent, now)
	if sfErr != nil {
		return nil, sfErr
	}
	if out.replay {
		span.SetAttributes(attribute.Bool(spanAttrIdempotencyReplay, true))
	}
	if shared {
		span.SetAttributes(attribute.Bool(spanAttrSingleflightShared, true))
	}
	return proto.CloneOf(newAdmittedUsageResponse(out, now)), nil
}

type seenBatchEntry struct {
	fingerprint string
	txID        string
	remaining   int64
	epoch       int64
}

var streamItemErrorStatus = map[codes.Code]ingestv1.IngestStatus{
	codes.ResourceExhausted: ingestv1.IngestStatus_INGEST_STATUS_REJECTED_QUOTA_EXCEEDED,
	codes.AlreadyExists:     ingestv1.IngestStatus_INGEST_STATUS_REJECTED_DUPLICATE_CONFLICT,
	codes.Aborted:           ingestv1.IngestStatus_INGEST_STATUS_REJECTED_DUPLICATE_IN_PROGRESS,
	codes.NotFound:          ingestv1.IngestStatus_INGEST_STATUS_REJECTED_NOT_FOUND,
}

func classifyStreamItemError(itemErr error) (ingestv1.IngestStatus, bool) {
	st, ok := streamItemErrorStatus[status.Code(itemErr)]
	return st, ok
}

func computeOverallStreamStatus(admittedCount, suppressedCount, rejectedCount int64, itemResults []*ingestv1.IngestItemResult) ingestv1.IngestStatus {
	if admittedCount > 0 || suppressedCount > 0 {
		return ingestv1.IngestStatus_INGEST_STATUS_ADMITTED
	}
	if rejectedCount == 0 {
		return ingestv1.IngestStatus_INGEST_STATUS_UNSPECIFIED
	}
	var commonStatus ingestv1.IngestStatus
	for _, res := range itemResults {
		if res == nil || res.GetAdmitted() {
			continue
		}
		st := res.GetStatus()
		if commonStatus == ingestv1.IngestStatus_INGEST_STATUS_UNSPECIFIED {
			commonStatus = st
			continue
		}
		if commonStatus != st {
			return ingestv1.IngestStatus_INGEST_STATUS_UNSPECIFIED
		}
	}
	return commonStatus
}

func (h *IngestHandler) IngestStream(stream ingestv1.IngestService_IngestStreamServer) (err error) {
	start := time.Now()
	h.metrics.IncActiveStreams()
	defer h.metrics.DecActiveStreams()
	defer func() {
		h.recordIngestMetrics(telemetry.MethodIngestStream, start, err)
	}()

	ctx := telemetry.ExtractGRPCTraceContext(stream.Context())
	ctx, span := h.tracer.Start(ctx, telemetry.MethodIngestStream, trace.WithSpanKind(trace.SpanKindServer))
	defer span.End()

	traceparent := telemetry.FormatTraceParent(span.SpanContext())
	var batchID string
	var totalReceived, admittedCount, rejectedCount, suppressedCount int64
	var itemResults []*ingestv1.IngestItemResult
	seenInBatch := make(map[string]seenBatchEntry)

	for {
		req, rErr := stream.Recv()
		if errors.Is(rErr, io.EOF) {
			break
		}
		if rErr != nil {
			telemetry.LoggerWithContext(ctx, h.logger).Warn("stream receive error", zap.Error(rErr))
			err = sanitizeStreamRecvError(rErr)
			return err
		}

		totalReceived++
		if totalReceived > h.maxStreamBatch {
			err = status.Errorf(codes.ResourceExhausted, "stream batch size exceeded maximum limit of %d items", h.maxStreamBatch)
			return err
		}
		if req == nil {
			rejectedCount++
			itemResults = append(itemResults, new(ingestv1.IngestItemResult{
				Status:       ingestv1.IngestStatus_INGEST_STATUS_REJECTED_INVALID_ARGUMENT,
				ErrorMessage: errMsgInvalidStreamItem,
			}))
			continue
		}
		if req.GetBatchId() != "" {
			if domain.ValidateIdentifier(req.GetBatchId()) != nil {
				rejectedCount++
				itemResults = append(itemResults, new(ingestv1.IngestItemResult{
					IdempotencyKey: req.GetIdempotencyKey(),
					Status:         ingestv1.IngestStatus_INGEST_STATUS_REJECTED_INVALID_ARGUMENT,
					ErrorMessage:   errMsgInvalidStreamItem,
				}))
				continue
			}
			if batchID == "" {
				batchID = req.GetBatchId()
			}
		}

		now := time.Now().UTC()
		item, rejStatus, vErr := validateIngestFields(
			ctx,
			req.GetTenantId(),
			req.GetAccountId(),
			req.GetMeterId(),
			req.GetIdempotencyKey(),
			req.GetDeltaMicro(),
			req.GetAmount(),
			req.GetEventTime(),
			req.GetDimensions(),
			req.GetMetadata(),
			now,
		)
		if vErr != nil {
			if status.Code(vErr) == codes.PermissionDenied {
				err = vErr
				return err
			}
			rejectedCount++
			msg := errMsgInvalidStreamItem
			if rejStatus == ingestv1.IngestStatus_INGEST_STATUS_REJECTED_CLOCK_SKEW {
				msg = vErr.Error()
			}
			itemResults = append(itemResults, new(ingestv1.IngestItemResult{
				IdempotencyKey: req.GetIdempotencyKey(),
				Status:         rejStatus,
				Admitted:       false,
				ErrorMessage:   msg,
			}))
			continue
		}

		flightKey := buildFlightKey(item.tenantID, item.idemKey)
		if seen, ok := seenInBatch[flightKey]; ok {
			if seen.fingerprint != item.fingerprint {
				rejectedCount++
				itemResults = append(itemResults, new(ingestv1.IngestItemResult{
					IdempotencyKey: item.idemKey,
					Status:         ingestv1.IngestStatus_INGEST_STATUS_REJECTED_DUPLICATE_CONFLICT,
					Admitted:       false,
					ErrorMessage:   errMsgIdempotencyConflict,
				}))
				continue
			}
			suppressedCount++
			itemResults = append(itemResults, newAdmittedStreamItem(item.idemKey, new(ingestOutcome{
				txID:      seen.txID,
				remaining: seen.remaining,
				epoch:     seen.epoch,
				replay:    true,
			})))
			continue
		}

		out, _, sfErr := h.executeSingleflightItem(ctx, item, telemetry.MethodIngestStream, traceparent, now)
		if sfErr != nil {
			itemStatus, isItemErr := classifyStreamItemError(sfErr)
			if itemStatus == ingestv1.IngestStatus_INGEST_STATUS_REJECTED_NOT_FOUND &&
				admittedCount == 0 && suppressedCount == 0 && len(itemResults) == 0 {
				err = sfErr
				return err
			}
			if !isItemErr {
				err = sfErr
				return err
			}
			rejectedCount++
			itemResults = append(itemResults, new(ingestv1.IngestItemResult{
				IdempotencyKey: item.idemKey,
				Status:         itemStatus,
				Admitted:       false,
				ErrorMessage:   sfErr.Error(),
			}))
			continue
		}

		seenInBatch[flightKey] = seenBatchEntry{
			fingerprint: item.fingerprint,
			txID:        out.txID,
			remaining:   out.remaining,
			epoch:       out.epoch,
		}
		if out.replay {
			suppressedCount++
		} else {
			admittedCount++
		}
		itemResults = append(itemResults, newAdmittedStreamItem(item.idemKey, out))
	}

	if batchID == "" {
		batchID = uuid.NewV7().String()
	}

	err = stream.SendAndClose(new(ingestv1.IngestStreamResponse{
		TotalReceived:   totalReceived,
		AdmittedCount:   admittedCount,
		RejectedCount:   rejectedCount,
		SuppressedCount: suppressedCount,
		BatchId:         batchID,
		ServerTime:      timestamppb.Now(),
		OverallStatus:   computeOverallStreamStatus(admittedCount, suppressedCount, rejectedCount, itemResults),
		ItemResults:     itemResults,
	}))
	return err
}

func buildFlightKey(tenantID uuid.UUID, idemKey string) string {
	var u [uuidStringLen]byte
	_, _ = tenantID.AppendText(u[:0])
	var b strings.Builder
	b.Grow(uuidStringLen + flightKeyDelimiterLen + len(idemKey))
	b.Write(u[:])
	b.WriteByte(flightKeyDelimiter)
	b.WriteString(idemKey)
	return b.String()
}
