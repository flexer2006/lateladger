package postgres

import (
	"context"
	"uuid"

	"github.com/flexer2006/lateledger/internal/domain"
)

type IdempotencyReplayLookup interface {
	LookupIdempotencyReplay(ctx context.Context, tenantID uuid.UUID, accountID, meterID, idempotencyKey string) (*domain.AdmissionResult, error)
}
