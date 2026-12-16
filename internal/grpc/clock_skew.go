package grpcservice

import (
	"time"

	"github.com/flexer2006/lateledger/internal/domain"
)

const (
	MaxFutureSkew = domain.MaxFutureClockSkew
	MaxStaleAge   = domain.MaxHistoricalAge
)

func ValidateClockSkew(eventTime, now time.Time) error {
	return ToGRPCStatus(domain.ValidateIngressTimestamp(eventTime, now))
}
