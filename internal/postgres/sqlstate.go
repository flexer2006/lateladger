package postgres

import (
	"errors"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

const (
	SQLStateUniqueViolation       = "23505"
	SQLStateCheckViolation        = "23514"
	SQLStateSerializationFailure  = "40001"
	SQLStateInsufficientPrivilege = "42501"
	SQLStateUndefinedFunction     = "42883"
)

func IsSerializationConflict(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrSerializationConflict) {
		return true
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr != nil {
		return pgErr.SQLState() == SQLStateSerializationFailure
	}
	return false
}

func IsWindowClosedError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrWindowClosed) || errors.Is(err, ErrAlreadyClosed) {
		return true
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr != nil && pgErr.SQLState() == SQLStateCheckViolation {
		return strings.Contains(pgErr.Message, "ILLEGAL_MUTATION") ||
			strings.Contains(pgErr.Message, "ILLEGAL_WINDOW_MUTATION") ||
			strings.Contains(pgErr.Message, "ILLEGAL_STATE_TRANSITION")
	}
	return false
}
