package domain

import (
	"errors"
	"fmt"
)

type ErrorCode string

const (
	CodeValidation          ErrorCode = "VALIDATION"
	CodeNotFound            ErrorCode = "NOT_FOUND"
	CodeQuotaExceeded       ErrorCode = "QUOTA_EXCEEDED"
	CodeDuplicateEvent      ErrorCode = "DUPLICATE_EVENT"
	CodeWindowClosed        ErrorCode = "WINDOW_CLOSED"
	CodeClockSkew           ErrorCode = "CLOCK_SKEW"
	CodeSerializationFailed ErrorCode = "SERIALIZATION_CONFLICT"
	CodeUnavailable         ErrorCode = "DEPENDENCY_UNAVAILABLE"
	CodeUnauthorizedTenant  ErrorCode = "UNAUTHORIZED_TENANT"
	CodeAccountInactive     ErrorCode = "ACCOUNT_INACTIVE"
	CodeTimeout             ErrorCode = "TIMEOUT"
	CodeCanceled            ErrorCode = "CANCELED"
	CodeInternal            ErrorCode = "INTERNAL"
)

const (
	ReasonQuotaExceeded    = "QUOTA_EXCEEDED"
	ReasonInvalidAmount    = "INVALID_AMOUNT"
	ReasonConsumedOverflow = "CONSUMED_OVERFLOW"
	ReasonUnknownStatus    = "UNKNOWN_STATUS"
)

var (
	ErrInvalidIdentifier           = errors.New("invalid identifier")
	ErrEmptyIdempotencyKey         = errors.New("f-idem01-empty-key: idempotency key cannot be empty")
	ErrIdempotencyKeyTooLong       = errors.New("f-idem02-key-too-long: idempotency key exceeds maximum length of 128 characters")
	ErrNonPositiveAmount           = errors.New("f-prec02-non-positive-amount: amount must be strictly greater than zero")
	ErrAmountOverflow              = errors.New("f-prec01-overflow: 64-bit signed integer addition overflow")
	ErrInvalidInterval             = errors.New("f-time03-invalid-interval: interval end time must be strictly after start time")
	ErrFutureClockSkew             = errors.New("f-time01-future-skew: event timestamp exceeds maximum permitted future clock skew (+5s)")
	ErrHistoricalStale             = errors.New("f-time02-historical-stale: event timestamp is older than maximum permitted historical retention (30d)")
	ErrInvalidTenantID             = errors.New("invalid tenant ID: must not be nil UUID")
	ErrEmptyName                   = errors.New("name must not be empty")
	ErrInvalidStatus               = errors.New("invalid entity status")
	ErrEmptyAccountID              = errors.New("account ID must not be empty")
	ErrInvalidCurrency             = errors.New("currency must be a 3-character ISO code")
	ErrInvalidAdmissionEpoch       = errors.New("admission epoch must be positive")
	ErrEmptyMeterID                = errors.New("meter ID must not be empty")
	ErrEmptyUnit                   = errors.New("unit must not be empty")
	ErrInvalidResetFreq            = errors.New("invalid reset frequency")
	ErrInvalidOverageLimit         = errors.New("overage limit must be non-positive (<= 0)")
	ErrNegativeAllocation          = errors.New("allocated amount must be non-negative")
	ErrNegativeConsumed            = errors.New("consumed amount must be non-negative")
	ErrEmptyEventID                = errors.New("event ID must not be empty")
	ErrEmptyWindowID               = errors.New("window ID must not be empty")
	ErrInvalidWindowBounds         = errors.New("window end time must be strictly after start time")
	ErrInvalidWatermark            = errors.New("watermark time must be greater than or equal to end time")
	ErrNegativeGracePeriod         = errors.New("grace period seconds must be non-negative")
	ErrInvalidStateTransition      = errors.New("illegal state transition")
	ErrInvalidSnapshotID           = errors.New("snapshot ID must not be nil UUID")
	ErrNegativeTotalAmount         = errors.New("total amount must be non-negative")
	ErrNegativeEventCount          = errors.New("event count must be non-negative")
	ErrInvalidPayloadChecksum      = errors.New("payload checksum must be 64-character SHA-256 hex string")
	ErrInvalidAdjustmentID         = errors.New("adjustment ID must not be nil UUID")
	ErrEmptyClosedWindowID         = errors.New("closed window ID must not be empty")
	ErrEmptyEffectiveWindowID      = errors.New("effective window ID must not be empty")
	ErrZeroAdjustmentAmount        = errors.New("adjustment amount must be non-zero")
	ErrInvalidAdjustmentReason     = errors.New("invalid adjustment reason")
	ErrEmptyConsumerGroup          = errors.New("consumer group must not be empty")
	ErrEmptyTopic                  = errors.New("topic must not be empty")
	ErrNegativePartition           = errors.New("partition must be non-negative")
	ErrNegativeLastProcessedOffset = errors.New("last processed offset must be non-negative")
	ErrInvalidFencingToken         = errors.New("fencing token must be at least 1")
	ErrEmptySealedBy               = errors.New("sealed_by must not be empty")
)

const (
	nilErrorString = "<nil>"
)

type Error struct {
	Err     error
	Code    ErrorCode
	Message string
}

func (e *Error) Error() string {
	if e == nil {
		return nilErrorString
	}
	if e.Err != nil {
		return fmt.Sprintf("[%s] %s: %v", e.Code, e.Message, e.Err)
	}
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func NewError(code ErrorCode, message string) *Error {
	return new(Error{
		Code:    code,
		Message: message,
	})
}

func WrapError(code ErrorCode, message string, err error) *Error {
	return new(Error{
		Err:     err,
		Code:    code,
		Message: message,
	})
}
