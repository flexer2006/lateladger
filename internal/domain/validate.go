package domain

import (
	"strings"
	"uuid"
)

const (
	isoCurrencyLen      = 3
	maxIdentifierLength = 64
)

func isValidIdentifierByte(c byte) bool {
	return (c >= 'A' && c <= 'Z') ||
		(c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') ||
		c == '.' || c == '_' || c == '-'
}

func ValidateIdentifier(val string) error {
	if len(val) == 0 || len(val) > maxIdentifierLength {
		return ErrInvalidIdentifier
	}
	for i := range len(val) {
		if !isValidIdentifierByte(val[i]) {
			return ErrInvalidIdentifier
		}
	}
	return nil
}

type uuidField struct {
	err error
	id  uuid.UUID
}

type textField struct {
	err error
	val string
}

type checkRule struct {
	err error
	bad bool
}

func validateUUIDs(fields ...uuidField) error {
	for _, f := range fields {
		if f.id == uuid.Nil() {
			return f.err
		}
	}
	return nil
}

func validateNonBlank(fields ...textField) error {
	for _, f := range fields {
		if strings.TrimSpace(f.val) == "" {
			return f.err
		}
	}
	return nil
}

func validateRules(rules ...checkRule) error {
	for _, r := range rules {
		if r.bad {
			return r.err
		}
	}
	return nil
}

func validateWindowDigestTotals(totalAmount, eventCount int64, checksum string) error {
	return validateRules(
		checkRule{err: ErrNegativeTotalAmount, bad: totalAmount < 0},
		checkRule{err: ErrNegativeEventCount, bad: eventCount < 0},
		checkRule{err: ErrInvalidPayloadChecksum, bad: len(checksum) != sha256HexLen},
	)
}
