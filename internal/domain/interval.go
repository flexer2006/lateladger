package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"
)

const (
	MaxFutureClockSkew = 5 * time.Second

	MaxHistoricalAge = 30 * 24 * time.Hour

	daysPerWeek             = 7
	isoMondayWeekdayOffset  = 6
	canonicalWindowTSLayout = "20060102T150405Z"
	canonicalWindowSep      = "_"
	canonicalWindowHashLen  = 8
	defaultWindowMeterLabel = "meter"
	windowSanitizeFallback  = '_'
)

type HalfOpenInterval struct {
	Start, End time.Time
}

func NewHalfOpenInterval(start, end time.Time) (HalfOpenInterval, error) {
	startUTC := start.UTC()
	endUTC := end.UTC()
	if endUTC.Compare(startUTC) <= 0 {
		return HalfOpenInterval{}, ErrInvalidInterval
	}
	return HalfOpenInterval{
		Start: startUTC,
		End:   endUTC,
	}, nil
}

func (i HalfOpenInterval) Contains(t time.Time) bool {
	tUTC := t.UTC()
	return tUTC.Compare(i.Start) >= 0 && tUTC.Compare(i.End) < 0
}

func (i HalfOpenInterval) Watermark(gracePeriod time.Duration) time.Time {
	return i.End.Add(gracePeriod).UTC()
}

func ValidateIngressTimestamp(eventTime, ingestTime time.Time) error {
	eUTC := eventTime.UTC()
	iUTC := ingestTime.UTC()

	if eUTC.Compare(iUTC.Add(MaxFutureClockSkew)) > 0 {
		return WrapError(CodeClockSkew, ErrFutureClockSkew.Error(), ErrFutureClockSkew)
	}

	if eUTC.Compare(iUTC.Add(-MaxHistoricalAge)) < 0 {
		return WrapError(CodeClockSkew, ErrHistoricalStale.Error(), ErrHistoricalStale)
	}

	return nil
}

func AlignedWindowBounds(t time.Time, freq ResetFrequency) (HalfOpenInterval, error) {
	u := t.UTC()
	var start, end time.Time
	switch freq {
	case ResetFrequencyHourly:
		start = u.Truncate(time.Hour)
		end = start.Add(time.Hour)
	case ResetFrequencyDaily:
		start = time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
		end = start.AddDate(0, 0, 1)
	case ResetFrequencyWeekly:
		offset := (int(u.Weekday()) + isoMondayWeekdayOffset) % daysPerWeek
		start = time.Date(u.Year(), u.Month(), u.Day()-offset, 0, 0, 0, 0, time.UTC)
		end = start.AddDate(0, 0, daysPerWeek)
	case ResetFrequencyMonthly, ResetFrequencyWindowAligned:
		start = time.Date(u.Year(), u.Month(), 1, 0, 0, 0, 0, time.UTC)
		end = start.AddDate(0, 1, 0)
	case ResetFrequencyNone:
		return HalfOpenInterval{}, ErrInvalidResetFreq
	default:
		return HalfOpenInterval{}, ErrInvalidResetFreq
	}
	return NewHalfOpenInterval(start, end)
}

func AdvanceWindowBounds(closedEnd, now time.Time, freq ResetFrequency) (HalfOpenInterval, error) {
	endUTC := closedEnd.UTC()
	target := now.UTC()
	if target.Before(endUTC) {
		target = endUTC
	}
	iv, err := AlignedWindowBounds(target, freq)
	if err != nil {
		return HalfOpenInterval{}, err
	}
	if iv.Start.Before(endUTC) {
		return NewHalfOpenInterval(endUTC, iv.End)
	}
	return iv, nil
}

func sanitizeWindowMeter(meterID string) string {
	trimmed := strings.TrimSpace(meterID)
	if trimmed == "" {
		return defaultWindowMeterLabel
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	for i := range len(trimmed) {
		c := trimmed[i]
		if isValidIdentifierByte(c) {
			b.WriteByte(c)
		} else {
			b.WriteByte(windowSanitizeFallback)
		}
	}
	return b.String()
}

func CanonicalWindowID(meterID string, start time.Time) string {
	ts := start.UTC().Format(canonicalWindowTSLayout)
	suffix := canonicalWindowSep + ts
	sanitized := sanitizeWindowMeter(meterID)
	if len(sanitized)+len(suffix) <= maxIdentifierLength {
		return sanitized + suffix
	}
	h := sha256.Sum256([]byte(meterID + suffix))
	hashSuffix := canonicalWindowSep + hex.EncodeToString(h[:canonicalWindowHashLen/2]) + suffix
	maxPrefix := maxIdentifierLength - len(hashSuffix)
	return sanitized[:maxPrefix] + hashSuffix
}
