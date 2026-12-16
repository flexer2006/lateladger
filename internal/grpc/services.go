package grpcservice

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"time"
	"uuid"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	ingestv1 "github.com/flexer2006/lateledger/api/proto/lateledger/ingest/v1"
	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

const (
	errMsgNilWindowCloser    = "closer service is not configured"
	errMsgNilQuotaTopUpper   = "quota service is not configured"
	errMsgNilBalanceReader   = "query service is not configured"
	errMsgInvalidWindowID    = "window_id must be a valid identifier"
	errMsgInvalidAmountDelta = "amount_delta must be strictly positive (> 0)"
	errMsgDuplicateTopUp     = "idempotency_key already used with conflicting top-up parameters"

	closerTracerName        = "lateledger.grpc.closer"
	quotaTracerName         = "lateledger.grpc.quota"
	queryTracerName         = "lateledger.grpc.query"
	methodCloseWindow       = "CloseWindow"
	methodTopUpQuota        = "TopUpQuota"
	methodGetAccountBalance = "GetAccountBalance"
	spanAttrWindowID        = "window_id"
	spanAttrForceClose      = "force_close"

	sha256HexLen            = sha256.Size * 2
	fingerprintStackBufSize = 256
	topUpFingerprintPrefix  = "topup:"
	topUpEventFieldSep      = ":"
)

type WindowCloser interface {
	CloseWindow(ctx context.Context, tenantID uuid.UUID, windowID string) ([]*domain.WindowSnapshot, error)
	GetWindowSeal(ctx context.Context, tenantID uuid.UUID, windowID string) (*domain.WindowSeal, error)
}

type QuotaTopUpper interface {
	TopUpQuota(ctx context.Context, tenantID uuid.UUID, accountID, meterID string, deltaMicro int64) (*domain.QuotaBalance, int64, error)
}

type AccountBalanceView struct {
	AccountID       string
	MeterID         string
	ActiveWindowID  string
	AllocatedAmount int64
	ConsumedAmount  int64
	RemainingAmount int64
	AdmissionEpoch  int64
	Version         int64
	Source          ingestv1.BalanceSource
}

type BalanceReader interface {
	GetAccountBalance(ctx context.Context, tenantID uuid.UUID, accountID, meterID string) (*AccountBalanceView, error)
}

type CloserHandler struct {
	ingestv1.UnimplementedCloserServiceServer
	closer WindowCloser
	tracer trace.Tracer
}

func NewCloserHandler(closer WindowCloser) *CloserHandler {
	return new(CloserHandler{
		closer: closer,
		tracer: otel.Tracer(closerTracerName),
	})
}

func startServiceSpan(ctx context.Context, tracer trace.Tracer, fallbackName, spanName string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	ctx = telemetry.ExtractGRPCTraceContext(ctx)
	if tracer == nil {
		tracer = otel.Tracer(fallbackName)
	}
	return tracer.Start(ctx, spanName, trace.WithSpanKind(trace.SpanKindServer), trace.WithAttributes(attrs...))
}

func validateServiceRequest(
	ctx context.Context,
	reqIsNil, depIsNil bool,
	nilDepMsg, rawTenantID, rawTargetID, invalidIDMsg string,
) (uuid.UUID, error) {
	if reqIsNil {
		return uuid.Nil(), status.Error(codes.InvalidArgument, errMsgNilRequest)
	}
	if depIsNil {
		return uuid.Nil(), status.Error(codes.Unavailable, nilDepMsg)
	}
	tenantID, err := parseAndAuthorizeTenant(ctx, rawTenantID)
	if err != nil {
		return uuid.Nil(), err
	}
	if domain.ValidateIdentifier(rawTargetID) != nil {
		return uuid.Nil(), status.Error(codes.InvalidArgument, invalidIDMsg)
	}
	return tenantID, nil
}

func (h *CloserHandler) CloseWindow(ctx context.Context, req *ingestv1.CloseWindowRequest) (*ingestv1.CloseWindowResponse, error) {
	var rawTenantID, windowID string
	if req != nil {
		rawTenantID, windowID = req.GetTenantId(), req.GetWindowId()
	}
	tenantID, err := validateServiceRequest(ctx, req == nil, h.closer == nil, errMsgNilWindowCloser, rawTenantID, windowID, errMsgInvalidWindowID)
	if err != nil {
		return nil, err
	}

	ctx, span := startServiceSpan(
		ctx,
		h.tracer,
		closerTracerName,
		methodCloseWindow,
		attribute.String(spanAttrTenantID, tenantID.String()),
		attribute.String(spanAttrWindowID, windowID),
		attribute.Bool(spanAttrForceClose, req.GetForceClose()),
	)
	defer span.End()

	snaps, closeErr := h.closer.CloseWindow(ctx, tenantID, req.GetWindowId())
	if closeErr != nil {
		return nil, mapAdmissionError(closeErr)
	}

	var totalAmount, eventCount int64
	var closedAt time.Time
	var checksum string
	summaries := make([]*ingestv1.WindowSnapshotSummary, 0, len(snaps))
	for _, snap := range snaps {
		if snap == nil {
			continue
		}
		totalAmount += snap.TotalAmount
		eventCount += snap.EventCount
		if closedAt.IsZero() && !snap.ClosedAt.IsZero() {
			closedAt = snap.ClosedAt
		}
		if checksum == "" {
			checksum = snap.PayloadChecksum
		}
		summaries = append(summaries, new(ingestv1.WindowSnapshotSummary{
			SnapshotId:      snap.SnapshotID.String(),
			AccountId:       snap.AccountID,
			MeterId:         snap.MeterID,
			TotalAmount:     snap.TotalAmount,
			EventCount:      snap.EventCount,
			PayloadChecksum: snap.PayloadChecksum,
		}))
	}

	if seal, sealErr := h.closer.GetWindowSeal(ctx, tenantID, req.GetWindowId()); sealErr == nil && seal != nil {
		totalAmount = seal.TotalMicrounits
		eventCount = seal.EventCount
		checksum = seal.SealSHA256
		if !seal.ClosedAt.IsZero() {
			closedAt = seal.ClosedAt
		}
	}
	if closedAt.IsZero() {
		closedAt = time.Now().UTC()
	}

	return new(ingestv1.CloseWindowResponse{
		WindowId:        req.GetWindowId(),
		Status:          string(domain.WindowStateClosed),
		TotalAmount:     totalAmount,
		EventCount:      eventCount,
		PayloadChecksum: checksum,
		ClosedAt:        timestamppb.New(closedAt.UTC()),
		Snapshots:       summaries,
	}), nil
}

type QuotaHandler struct {
	ingestv1.UnimplementedQuotaServiceServer
	topUpper QuotaTopUpper
	idem     IdempotencyCoordinator
	tracer   trace.Tracer
}

func NewQuotaHandler(topUpper QuotaTopUpper, idem IdempotencyCoordinator) *QuotaHandler {
	return new(QuotaHandler{
		topUpper: topUpper,
		idem:     idem,
		tracer:   otel.Tracer(quotaTracerName),
	})
}

func topUpFingerprint(accountID, meterID string, amountDelta int64, reason string) string {
	var stackBuf [fingerprintStackBufSize]byte
	buf := slices.Grow(stackBuf[:0], len(topUpFingerprintPrefix)+len(accountID)+len(meterID)+len(reason)+32)
	buf = append(buf, topUpFingerprintPrefix...)
	buf = strconv.AppendInt(buf, int64(len(accountID)), decimalBase)
	buf = append(buf, ':')
	buf = append(buf, accountID...)
	buf = append(buf, 0)
	buf = strconv.AppendInt(buf, int64(len(meterID)), decimalBase)
	buf = append(buf, ':')
	buf = append(buf, meterID...)
	buf = append(buf, 0)
	buf = strconv.AppendInt(buf, amountDelta, decimalBase)
	buf = append(buf, 0)
	buf = append(buf, reason...)
	sum := sha256.Sum256(buf)
	var dst [sha256HexLen]byte
	hex.Encode(dst[:], sum[:])
	return string(dst[:])
}

func encodeTopUpMetadata(allocated, consumed, version int64, updatedAt time.Time) string {
	var b strings.Builder
	b.Grow(64)
	b.WriteString(topUpFingerprintPrefix)
	b.WriteString(strconv.FormatInt(allocated, decimalBase))
	b.WriteString(topUpEventFieldSep)
	b.WriteString(strconv.FormatInt(consumed, decimalBase))
	b.WriteString(topUpEventFieldSep)
	b.WriteString(strconv.FormatInt(version, decimalBase))
	b.WriteString(topUpEventFieldSep)
	b.WriteString(strconv.FormatInt(updatedAt.UTC().UnixNano(), decimalBase))
	return b.String()
}

func decodeTopUpMetadata(raw string) (allocated, consumed, version int64, updatedAt time.Time, ok bool) {
	rest, hasPrefix := strings.CutPrefix(raw, topUpFingerprintPrefix)
	if !hasPrefix {
		return 0, 0, 0, time.Time{}, false
	}
	allocStr, rest, ok1 := strings.Cut(rest, topUpEventFieldSep)
	consStr, rest, ok2 := strings.Cut(rest, topUpEventFieldSep)
	verStr, nsStr, ok3 := strings.Cut(rest, topUpEventFieldSep)
	if !ok1 || !ok2 || !ok3 || strings.Contains(nsStr, topUpEventFieldSep) {
		return 0, 0, 0, time.Time{}, false
	}
	allocVal, err1 := strconv.ParseInt(allocStr, decimalBase, 64)
	consVal, err2 := strconv.ParseInt(consStr, decimalBase, 64)
	verVal, err3 := strconv.ParseInt(verStr, decimalBase, 64)
	nsVal, err4 := strconv.ParseInt(nsStr, decimalBase, 64)
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil {
		return 0, 0, 0, time.Time{}, false
	}
	return allocVal, consVal, verVal, time.Unix(0, nsVal).UTC(), true
}

func (h *QuotaHandler) TopUpQuota(ctx context.Context, req *ingestv1.TopUpQuotaRequest) (*ingestv1.TopUpQuotaResponse, error) {
	var rawTenantID, accountID string
	if req != nil {
		rawTenantID, accountID = req.GetTenantId(), req.GetAccountId()
	}
	tenantID, err := validateServiceRequest(ctx, req == nil, h.topUpper == nil, errMsgNilQuotaTopUpper, rawTenantID, accountID, errMsgInvalidAccountID)
	if err != nil {
		return nil, err
	}
	if domain.ValidateIdentifier(req.GetMeterId()) != nil {
		return nil, status.Error(codes.InvalidArgument, errMsgInvalidMeterID)
	}
	if req.GetAmountDelta() <= 0 {
		return nil, status.Error(codes.InvalidArgument, errMsgInvalidAmountDelta)
	}
	if domain.ValidateIdempotencyKey(req.GetIdempotencyKey()) != nil {
		return nil, status.Error(codes.InvalidArgument, errMsgInvalidIdempotencyKey)
	}

	ctx, span := startServiceSpan(
		ctx,
		h.tracer,
		quotaTracerName,
		methodTopUpQuota,
		attribute.String(spanAttrTenantID, tenantID.String()),
		attribute.String(spanAttrAccountID, accountID),
		attribute.String(spanAttrMeterID, req.GetMeterId()),
		attribute.Int64(spanAttrDeltaMicro, req.GetAmountDelta()),
	)
	defer span.End()

	var claimNonce string
	fp := topUpFingerprint(req.GetAccountId(), req.GetMeterId(), req.GetAmountDelta(), req.GetReason())
	if h.idem != nil {
		claim, claimErr := h.idem.ClaimIdempotency(ctx, tenantID, req.GetAccountId(), req.GetMeterId(), req.GetIdempotencyKey(), fp, DefaultIdemKeyTTL)
		if claimErr != nil {
			return nil, mapAdmissionError(claimErr)
		}
		if claim != nil {
			switch claim.Status {
			case IdempotencyConflict:
				return nil, ToGRPCStatus(domain.NewError(domain.CodeDuplicateEvent, errMsgDuplicateTopUp))
			case IdempotencyInProgress:
				return nil, status.Error(codes.Aborted, errMsgDuplicateInProgress)
			case IdempotencyFinalized:
				if claim.Record.Fingerprint != "" && claim.Record.Fingerprint != fp {
					return nil, ToGRPCStatus(domain.NewError(domain.CodeDuplicateEvent, errMsgDuplicateTopUp))
				}
				allocAmt, consAmt, ver, updAt, parsed := decodeTopUpMetadata(claim.Record.EventID)
				if !parsed {
					updAt = time.Now().UTC()
				}
				return new(ingestv1.TopUpQuotaResponse{
					AllocatedAmount: allocAmt,
					ConsumedAmount:  consAmt,
					RemainingAmount: claim.Record.Remaining,
					Version:         ver,
					UpdatedAt:       timestamppb.New(updAt),
					AdmissionEpoch:  claim.Record.Epoch,
				}), nil
			case IdempotencyClaimed:
				claimNonce = claim.Record.Nonce
			}
		}
	}

	qb, epoch, topErr := h.topUpper.TopUpQuota(ctx, tenantID, req.GetAccountId(), req.GetMeterId(), req.GetAmountDelta())
	if topErr != nil {
		if h.idem != nil && claimNonce != "" {
			relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultRefundTimeout)
			_ = h.idem.ReleaseIdempotency(relCtx, tenantID, req.GetIdempotencyKey(), claimNonce)
			cancel()
		}
		return nil, mapAdmissionError(topErr)
	}

	updatedAt := qb.LastReconciledAt
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}

	if h.idem != nil && claimNonce != "" {
		finCtx, finCancel := context.WithTimeout(context.WithoutCancel(ctx), defaultRefundTimeout)
		_ = h.idem.FinalizeIdempotency(finCtx, tenantID, req.GetIdempotencyKey(), claimNonce, IdempotencyRecord{
			State:       idempotencyStateFinalized,
			Fingerprint: fp,
			EventID:     encodeTopUpMetadata(qb.AllocatedAmount, qb.ConsumedAmount, qb.Version, updatedAt),
			Remaining:   qb.RemainingAmount,
			Epoch:       epoch,
		}, DefaultIdemKeyTTL)
		finCancel()
	}

	return new(ingestv1.TopUpQuotaResponse{
		AllocatedAmount: qb.AllocatedAmount,
		ConsumedAmount:  qb.ConsumedAmount,
		RemainingAmount: qb.RemainingAmount,
		Version:         qb.Version,
		UpdatedAt:       timestamppb.New(updatedAt.UTC()),
		AdmissionEpoch:  epoch,
	}), nil
}

type QueryHandler struct {
	ingestv1.UnimplementedQueryServiceServer
	reader BalanceReader
	tracer trace.Tracer
}

func NewQueryHandler(reader BalanceReader) *QueryHandler {
	return new(QueryHandler{
		reader: reader,
		tracer: otel.Tracer(queryTracerName),
	})
}

func (h *QueryHandler) GetAccountBalance(ctx context.Context, req *ingestv1.GetAccountBalanceRequest) (*ingestv1.GetAccountBalanceResponse, error) {
	var rawTenantID, accountID string
	if req != nil {
		rawTenantID, accountID = req.GetTenantId(), req.GetAccountId()
	}
	tenantID, err := validateServiceRequest(ctx, req == nil, h.reader == nil, errMsgNilBalanceReader, rawTenantID, accountID, errMsgInvalidAccountID)
	if err != nil {
		return nil, err
	}
	if req.GetMeterId() != "" && domain.ValidateIdentifier(req.GetMeterId()) != nil {
		return nil, status.Error(codes.InvalidArgument, errMsgInvalidMeterID)
	}

	ctx, span := startServiceSpan(
		ctx,
		h.tracer,
		queryTracerName,
		methodGetAccountBalance,
		attribute.String(spanAttrTenantID, tenantID.String()),
		attribute.String(spanAttrAccountID, accountID),
		attribute.String(spanAttrMeterID, req.GetMeterId()),
	)
	defer span.End()

	view, readErr := h.reader.GetAccountBalance(ctx, tenantID, req.GetAccountId(), req.GetMeterId())
	if readErr != nil {
		return nil, mapAdmissionError(readErr)
	}
	if view == nil {
		return nil, ToGRPCStatus(domain.NewError(domain.CodeNotFound, errMsgAccountMeterNotFound))
	}

	return new(ingestv1.GetAccountBalanceResponse{
		AccountId:       view.AccountID,
		MeterId:         view.MeterID,
		RemainingAmount: view.RemainingAmount,
		ConsumedAmount:  view.ConsumedAmount,
		AllocatedAmount: view.AllocatedAmount,
		ActiveWindowId:  view.ActiveWindowID,
		Source:          view.Source,
		AdmissionEpoch:  view.AdmissionEpoch,
		Version:         view.Version,
	}), nil
}
