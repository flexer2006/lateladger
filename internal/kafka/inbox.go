package kafka

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

const (
	defaultFencingToken       int64 = 1
	uninitializedInboxToken   int64 = 0
	uninitializedInboxOffset  int64 = -1
	defaultOpenWindowGrace          = 15 * time.Minute
	defaultOpenWindowGraceSec int32 = 900
	inboxTracerName                 = "lateledger.kafka.inbox"
	consumeSpanName                 = "kafka.consume"
	traceParentHeaderKey            = "traceparent"
)

var (
	ErrZombieConsumer        = errors.New("zombie consumer detected: partition fencing token superseded")
	ErrSerializationConflict = errors.New("postgres serialization conflict")
	ErrCorruptRecord         = errors.New("corrupt usage event record")
)

type CorruptRecordError struct {
	Cause     error
	Topic     string
	Offset    int64
	Partition int32
}

func (e *CorruptRecordError) Error() string {
	return fmt.Sprintf("corrupt message payload at offset %d: %v", e.Offset, e.Cause)
}

func (e *CorruptRecordError) Unwrap() []error {
	return []error{ErrCorruptRecord, e.Cause}
}

type serializationConflictError struct {
	cause error
	op    string
}

func (e *serializationConflictError) Error() string {
	return fmt.Sprintf("%s: %v", e.op, e.cause)
}

func (e *serializationConflictError) Unwrap() []error {
	return []error{ErrSerializationConflict, e.cause}
}

func IsSerializationConflict(err error) bool {
	if errors.Is(err, ErrSerializationConflict) {
		return true
	}
	return postgres.IsSerializationConflict(err)
}

func wrapTxError(op string, err error) error {
	if err == nil {
		return nil
	}
	if IsSerializationConflict(err) && !errors.Is(err, ErrSerializationConflict) {
		return new(serializationConflictError{op: op, cause: err})
	}
	return fmt.Errorf("%s: %w", op, err)
}

type InboxStore interface {
	PoolProvider
	GetWindowByIDTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, windowID string) (*domain.BillingWindow, error)
	ResolveWindowForEventTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, meterID string, eventTime time.Time) (*domain.BillingWindow, error)
	InsertUsageEvent(ctx context.Context, tx pgx.Tx, event *domain.UsageEvent) (bool, error)
	IncrementQuotaConsumed(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, accountID, meterID string, amount int64) error
	EnsureEffectiveOpenWindowTx(ctx context.Context, tx pgx.Tx, closedWin *domain.BillingWindow, now time.Time) (*domain.BillingWindow, error)
	RecordLateAdjustment(ctx context.Context, tx pgx.Tx, adj *domain.LateAdjustment) error
	UpdateConsumerInbox(ctx context.Context, tx pgx.Tx, inbox *domain.KafkaConsumerInbox) error
}

type ShareWindowReader interface {
	GetWindowByIDForShareTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, windowID string) (*domain.BillingWindow, error)
}

type OpenWindowProvisioner interface {
	GetMeterTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, meterID string) (*domain.Meter, error)
	EnsureOpenWindowTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, meterID string, startTime, endTime, watermarkTime time.Time, gracePeriodSec int32) (*domain.BillingWindow, error)
}

type ReservationSettler interface {
	SettleCommittedReservationTx(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, accountID, idempotencyKey string) (bool, error)
}

type TxContextBinder interface {
	BindTxSessionContext(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, traceparent string) error
}

type consumedEvent struct {
	span  trace.Span
	event *domain.UsageEvent
}

type BatchProcessor struct {
	repo                 InboxStore
	codec                EventCodec
	tracer               trace.Tracer
	metrics              *telemetry.Metrics
	fencingTokens        map[int32]int64
	beginTxFunc          func(ctx context.Context) (pgx.Tx, error)
	consumerGroup, topic string
	mu                   sync.RWMutex
}

func (p *BatchProcessor) SetMetrics(m *telemetry.Metrics) {
	p.metrics = m
}

func NewBatchProcessor(repo InboxStore, codec EventCodec, group, topic string) *BatchProcessor {
	if codec == nil {
		codec = NewJSONCodec()
	}
	return new(BatchProcessor{
		repo:          repo,
		codec:         codec,
		consumerGroup: group,
		topic:         topic,
		tracer:        otel.Tracer(inboxTracerName),
		fencingTokens: make(map[int32]int64),
	})
}

func (p *BatchProcessor) SetPartitionFencingToken(partition int32, token int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.fencingTokens[partition] = token
}

func (p *BatchProcessor) GetPartitionFencingToken(partition int32) int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	token := p.fencingTokens[partition]
	if token < defaultFencingToken {
		return defaultFencingToken
	}
	return token
}

func (p *BatchProcessor) beginTx(ctx context.Context) (pgx.Tx, error) {
	p.mu.RLock()
	fn := p.beginTxFunc
	p.mu.RUnlock()

	if fn != nil {
		return fn(ctx)
	}
	if p.repo == nil || p.repo.Pool() == nil {
		return nil, errors.New("repository or database pool is nil")
	}
	return p.repo.Pool().BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
}

func (p *BatchProcessor) ProcessPartitionBatch(ctx context.Context, partition int32, records []*kgo.Record) (retErr error) {
	if len(records) == 0 {
		return nil
	}

	batchStart := time.Now()
	maxOffset := records[len(records)-1].Offset
	assignedToken := p.GetPartitionFencingToken(partition)

	tx, err := p.beginTx(ctx)
	if err != nil {
		return wrapTxError("failed to begin batch tx", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var currentToken, lastProcessedOffset int64
	err = tx.QueryRow(ctx, postgres.AnnotateSQL(ctx, lockInboxSQL), p.consumerGroup, p.topic, partition).Scan(&currentToken, &lastProcessedOffset)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return wrapTxError("failed to lock consumer inbox", err)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		currentToken = uninitializedInboxToken
		lastProcessedOffset = uninitializedInboxOffset
	}

	if currentToken > assignedToken {
		return fmt.Errorf("%w: current DB token %d > worker assigned token %d", ErrZombieConsumer, currentToken, assignedToken)
	}

	var consumedCount, redeliveryCount, duplicateCount, lateAdjustedCount int
	eventsByTenant := make(map[uuid.UUID][]consumedEvent)
	defer func() {
		endBatchSpans(eventsByTenant, retErr)
	}()

	for _, rec := range records {
		recCtx := ExtractTraceContext(ctx, rec.Headers)
		recCtx, recSpan := p.tracer.Start(recCtx, consumeSpanName, trace.WithSpanKind(trace.SpanKindConsumer))

		consumedCount++

		if rec.Offset <= lastProcessedOffset {
			redeliveryCount++
			recSpan.End()
			continue
		}

		event, decErr := p.codec.Decode(rec.Value)
		if decErr != nil {
			recSpan.RecordError(decErr)
			recSpan.SetStatus(codes.Error, decErr.Error())
			recSpan.End()
			return new(CorruptRecordError{
				Topic:     rec.Topic,
				Partition: partition,
				Offset:    rec.Offset,
				Cause:     decErr,
			})
		}

		carrier := (*RecordHeaderCarrier)(&rec.Headers)
		traceparent := carrier.Get(traceParentHeaderKey)
		if traceparent != "" {
			event.TraceContext = traceparent
		} else if sc := trace.SpanFromContext(recCtx).SpanContext(); sc.IsValid() {
			event.TraceContext = telemetry.FormatTraceParent(sc)
		}

		eventsByTenant[event.TenantID] = append(eventsByTenant[event.TenantID], consumedEvent{
			span:  recSpan,
			event: event,
		})
	}

	if len(eventsByTenant) == 1 {
		for tenantID, items := range eventsByTenant {
			dups, late, tenantErr := applyTenantEventsTx(ctx, tx, p.repo, tenantID, items)
			if tenantErr != nil {
				return wrapTxError("failed processing tenant batch", tenantErr)
			}
			duplicateCount += dups
			lateAdjustedCount += late
		}
	} else if len(eventsByTenant) > 1 {
		for _, tenantID := range slices.SortedFunc(maps.Keys(eventsByTenant), uuid.UUID.Compare) {
			dups, late, tenantErr := applyTenantEventsTx(ctx, tx, p.repo, tenantID, eventsByTenant[tenantID])
			if tenantErr != nil {
				return wrapTxError("failed processing tenant batch", tenantErr)
			}
			duplicateCount += dups
			lateAdjustedCount += late
		}
	}

	inboxRecord := new(domain.KafkaConsumerInbox{
		ConsumerGroup:       p.consumerGroup,
		Topic:               p.topic,
		Partition:           int(partition),
		LastProcessedOffset: maxOffset,
		FencingToken:        assignedToken,
	})
	if inboxErr := p.repo.UpdateConsumerInbox(ctx, tx, inboxRecord); inboxErr != nil {
		return wrapTxError("failed updating consumer inbox offset", inboxErr)
	}

	if commitErr := tx.Commit(ctx); commitErr != nil {
		return wrapTxError("failed to commit postgres batch transaction", commitErr)
	}

	p.metrics.RecordInboxBatch(
		p.topic,
		partition,
		time.Since(batchStart),
		consumedCount,
		redeliveryCount,
		duplicateCount,
		lateAdjustedCount,
	)

	return nil
}

func endBatchSpans(eventsByTenant map[uuid.UUID][]consumedEvent, batchErr error) {
	for _, items := range eventsByTenant {
		for _, item := range items {
			if item.span == nil {
				continue
			}
			if batchErr != nil {
				item.span.RecordError(batchErr)
				item.span.SetStatus(codes.Error, batchErr.Error())
			}
			item.span.End()
		}
	}
}

func applyTenantEventsTx(
	ctx context.Context,
	tx pgx.Tx,
	repo InboxStore,
	tenantID uuid.UUID,
	items []consumedEvent,
) (duplicateCount, lateAdjustedCount int, err error) {
	if _, setErr := tx.Exec(ctx, postgres.AnnotateSQL(ctx, trimmedSetTenantSQL), tenantID.String()); setErr != nil {
		return 0, 0, fmt.Errorf("failed setting tenant RLS context for %s: %w", tenantID, setErr)
	}

	shareReader, hasShareReader := repo.(ShareWindowReader)
	provisioner, hasProvisioner := repo.(OpenWindowProvisioner)
	settler, hasSettler := repo.(ReservationSettler)
	binder, hasBinder := repo.(TxContextBinder)
	var lastBoundTraceparent string

	for _, item := range items {
		event := new(*item.event)
		eventCtx := ctx
		if item.span != nil {
			eventCtx = trace.ContextWithSpan(ctx, item.span)
			if event.TraceContext == "" {
				if sc := item.span.SpanContext(); sc.IsValid() {
					event.TraceContext = telemetry.FormatTraceParent(sc)
				}
			}
		}

		if hasBinder && event.TraceContext != "" && event.TraceContext != lastBoundTraceparent {
			if bindErr := binder.BindTxSessionContext(eventCtx, tx, tenantID, event.TraceContext); bindErr != nil {
				return 0, 0, fmt.Errorf("failed binding traceparent session context for event %s: %w", event.EventID, bindErr)
			}
			lastBoundTraceparent = event.TraceContext
		}

		targetWin, winErr := resolveTargetWindowForEventTx(eventCtx, tx, repo, shareReader, hasShareReader, provisioner, hasProvisioner, tenantID, event)
		if winErr != nil {
			return 0, 0, winErr
		}

		var closedWin *domain.BillingWindow
		switch {
		case targetWin == nil:
			event.TargetWindowID = ""
		case targetWin.Status == domain.WindowStateOpen || targetWin.Status == domain.WindowStatePendingClose:
			event.TargetWindowID = targetWin.WindowID
		case targetWin.Status == domain.WindowStateClosed || targetWin.Status == domain.WindowStateArchived:
			closedWin = targetWin
			event.TargetWindowID = ""
		default:
			event.TargetWindowID = ""
		}

		inserted, insErr := repo.InsertUsageEvent(eventCtx, tx, event)
		if insErr != nil {
			return 0, 0, fmt.Errorf("failed inserting usage event %s: %w", event.EventID, insErr)
		}
		if !inserted {
			duplicateCount++
			continue
		}

		var settled bool
		if hasSettler {
			var settleErr error
			settled, settleErr = settler.SettleCommittedReservationTx(eventCtx, tx, event.TenantID, event.AccountID, event.IdempotencyKey)
			if settleErr != nil {
				return 0, 0, fmt.Errorf("failed settling reservation for event %s: %w", event.EventID, settleErr)
			}
		}

		if !event.Degraded && !settled {
			if incErr := repo.IncrementQuotaConsumed(eventCtx, tx, event.TenantID, event.AccountID, event.MeterID, event.Amount); incErr != nil {
				return 0, 0, fmt.Errorf("failed syncing quota balance for event %s: %w", event.EventID, incErr)
			}
		}

		if closedWin != nil {
			now := time.Now().UTC()
			effectiveWin, effErr := repo.EnsureEffectiveOpenWindowTx(eventCtx, tx, closedWin, now)
			if effErr != nil {
				return 0, 0, fmt.Errorf("failed resolving effective open window for late event %s: %w", event.EventID, effErr)
			}

			adj := new(domain.LateAdjustment{
				AdjustmentID:      uuid.NewV7(),
				TenantID:          tenantID,
				SourceEventID:     event.EventID,
				ClosedWindowID:    closedWin.WindowID,
				EffectiveWindowID: effectiveWin.WindowID,
				AccountID:         event.AccountID,
				MeterID:           event.MeterID,
				Amount:            event.Amount,
				Reason:            domain.AdjustmentReasonLateArrival,
				CreatedAt:         now,
			})
			if recErr := repo.RecordLateAdjustment(eventCtx, tx, adj); recErr != nil {
				return 0, 0, fmt.Errorf("failed recording late adjustment for event %s: %w", event.EventID, recErr)
			}
			lateAdjustedCount++
		}
	}

	return duplicateCount, lateAdjustedCount, nil
}

func resolveTargetWindowForEventTx(
	ctx context.Context,
	tx pgx.Tx,
	repo InboxStore,
	shareReader ShareWindowReader,
	hasShareReader bool,
	provisioner OpenWindowProvisioner,
	hasProvisioner bool,
	tenantID uuid.UUID,
	event *domain.UsageEvent,
) (*domain.BillingWindow, error) {
	var targetWin *domain.BillingWindow
	if event.TargetWindowID != "" {
		var stampedWin *domain.BillingWindow
		var sErr error
		if hasShareReader {
			stampedWin, sErr = shareReader.GetWindowByIDForShareTx(ctx, tx, tenantID, event.TargetWindowID)
		} else {
			stampedWin, sErr = repo.GetWindowByIDTx(ctx, tx, tenantID, event.TargetWindowID)
		}
		if sErr != nil && !errors.Is(sErr, postgres.ErrNotFound) {
			return nil, fmt.Errorf("failed checking target window %s for event %s: %w", event.TargetWindowID, event.EventID, sErr)
		}
		if stampedWin != nil && (stampedWin.MeterID == "" || stampedWin.MeterID == event.MeterID) {
			targetWin = stampedWin
		} else {
			event.TargetWindowID = ""
		}
	}

	if targetWin == nil {
		resolvedWin, rErr := repo.ResolveWindowForEventTx(ctx, tx, tenantID, event.MeterID, event.EventTime)
		if rErr != nil && !errors.Is(rErr, postgres.ErrNotFound) {
			return nil, fmt.Errorf("failed resolving billing window for event %s: %w", event.EventID, rErr)
		}
		targetWin = resolvedWin
	}

	if targetWin == nil && hasProvisioner && event.MeterID != "" {
		meter, mErr := provisioner.GetMeterTx(ctx, tx, tenantID, event.MeterID)
		if mErr != nil && !errors.Is(mErr, postgres.ErrNotFound) {
			return nil, fmt.Errorf("failed loading meter %s for event %s: %w", event.MeterID, event.EventID, mErr)
		}
		if meter != nil {
			iv, ivErr := domain.AlignedWindowBounds(event.EventTime, meter.ResetFrequency)
			if ivErr == nil {
				provisioned, pErr := provisioner.EnsureOpenWindowTx(
					ctx,
					tx,
					tenantID,
					event.MeterID,
					iv.Start,
					iv.End,
					iv.Watermark(defaultOpenWindowGrace),
					defaultOpenWindowGraceSec,
				)
				if pErr != nil {
					return nil, fmt.Errorf("failed provisioning open window for event %s: %w", event.EventID, pErr)
				}
				targetWin = provisioned
			}
		}
	}

	return targetWin, nil
}
