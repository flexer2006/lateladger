package domain

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"time"
	"uuid"
)

const (
	MaxIdempotencyKeyLength = 128

	emptySHA256Hex          = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	sha256HexLen            = sha256.Size * 2
	fingerprintStackBufSize = 256
	uuidByteLen             = 16
	uuidTextLen             = 36
	decimalBase             = 10
	checksumItemSep         = ','
	checksumFieldSep        = ':'
	fingerprintSep          = ':'
	fingerprintNullSep      = 0
	eventUUIDPrefix         = "lateledger:event:"
	uuidVersionByteIdx      = 6
	uuidVersionMask         = 0x0f
	uuidVersion4Bits        = 0x40
	uuidVariantByteIdx      = 8
	uuidVariantMask         = 0x3f
	uuidVariantRFC4122Bits  = 0x80
)

type EventDigestItem struct {
	EventTime time.Time
	EventID   string
	Amount    int64
}

func ComputeSnapshotChecksum(items []EventDigestItem) string {
	if len(items) == 0 {
		return emptySHA256Hex
	}

	sorted := slices.Clone(items)

	slices.SortFunc(sorted, func(a, b EventDigestItem) int {
		return cmp.Or(
			a.EventTime.UTC().Compare(b.EventTime.UTC()),
			cmp.Compare(a.EventID, b.EventID),
			cmp.Compare(a.Amount, b.Amount),
		)
	})

	hasher := sha256.New()
	var scratch [fingerprintStackBufSize]byte
	buf := scratch[:0]
	for i, item := range sorted {
		buf = buf[:0]
		if i > 0 {
			buf = append(buf, checksumItemSep)
		}
		buf = append(buf, item.EventID...)
		buf = append(buf, checksumFieldSep)
		buf = strconv.AppendInt(buf, item.Amount, decimalBase)
		hasher.Write(buf)
	}

	var digest [sha256.Size]byte
	hasher.Sum(digest[:0])
	var dst [sha256HexLen]byte
	hex.Encode(dst[:], digest[:])
	return string(dst[:])
}

func ValidateIdempotencyKey(key string) error {
	if strings.TrimSpace(key) == "" {
		return ErrEmptyIdempotencyKey
	}
	if len(key) > MaxIdempotencyKeyLength {
		return ErrIdempotencyKeyTooLong
	}
	for i := range len(key) {
		if !isValidIdentifierByte(key[i]) {
			return ErrInvalidIdentifier
		}
	}
	return nil
}

func IdempotencyKey(key string) string {
	h := sha256.Sum256([]byte(key))
	var dst [sha256HexLen]byte
	hex.Encode(dst[:], h[:])
	return string(dst[:])
}

func ScopedFingerprint(tenantID, key string) string {
	totalLen := len(tenantID) + 1 + len(key)
	var stackBuf [fingerprintStackBufSize]byte
	payload := slices.Grow(stackBuf[:0], totalLen)
	payload = append(payload, tenantID...)
	payload = append(payload, fingerprintSep)
	payload = append(payload, key...)
	h := sha256.Sum256(payload)
	var dst [sha256HexLen]byte
	hex.Encode(dst[:], h[:])
	return string(dst[:])
}

func ScopedAccountFingerprint(tenantID, accountID, key string) string {
	totalLen := len(tenantID) + 1 + len(accountID) + 1 + len(key)
	var stackBuf [fingerprintStackBufSize]byte
	payload := slices.Grow(stackBuf[:0], totalLen)
	payload = append(payload, tenantID...)
	payload = append(payload, fingerprintNullSep)
	payload = append(payload, accountID...)
	payload = append(payload, fingerprintNullSep)
	payload = append(payload, key...)
	h := sha256.Sum256(payload)
	var dst [sha256HexLen]byte
	hex.Encode(dst[:], h[:])
	return string(dst[:])
}

func deriveUUIDv4Bytes(payload []byte) uuid.UUID {
	h := sha256.Sum256(payload)
	var b uuid.UUID
	copy(b[:], h[:uuidByteLen])
	b[uuidVersionByteIdx] = (b[uuidVersionByteIdx] & uuidVersionMask) | uuidVersion4Bits
	b[uuidVariantByteIdx] = (b[uuidVariantByteIdx] & uuidVariantMask) | uuidVariantRFC4122Bits
	return b
}

func DeriveDeterministicUUIDv4(seed string) uuid.UUID {
	return deriveUUIDv4Bytes([]byte(seed))
}

func RequestFingerprint(accountID, meterID string, deltaMicro int64) string {
	var stackBuf [fingerprintStackBufSize]byte
	buf := slices.Grow(stackBuf[:0], len(accountID)+len(meterID)+fingerprintStackBufSize)
	buf = strconv.AppendInt(buf, int64(len(accountID)), decimalBase)
	buf = append(buf, checksumFieldSep)
	buf = append(buf, accountID...)
	buf = append(buf, fingerprintNullSep)
	buf = strconv.AppendInt(buf, int64(len(meterID)), decimalBase)
	buf = append(buf, checksumFieldSep)
	buf = append(buf, meterID...)
	buf = append(buf, fingerprintNullSep)
	buf = strconv.AppendInt(buf, deltaMicro, decimalBase)

	sum := sha256.Sum256(buf)
	var dst [sha256HexLen]byte
	hex.Encode(dst[:], sum[:])
	return string(dst[:])
}

func DeterministicEventUUID(tenantID, accountID, key string) string {
	totalLen := len(eventUUIDPrefix) + len(tenantID) + 1 + len(accountID) + 1 + len(key)
	var stackBuf [fingerprintStackBufSize]byte
	payload := slices.Grow(stackBuf[:0], totalLen)
	payload = append(payload, eventUUIDPrefix...)
	payload = append(payload, tenantID...)
	payload = append(payload, fingerprintNullSep)
	payload = append(payload, accountID...)
	payload = append(payload, fingerprintNullSep)
	payload = append(payload, key...)
	var txt [uuidTextLen]byte
	out, _ := deriveUUIDv4Bytes(payload).AppendText(txt[:0])
	return string(out)
}
