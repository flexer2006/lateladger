package domain

import (
	"errors"
	"testing"
	"time"
)

func mustNewHalfOpenInterval(start, end time.Time) HalfOpenInterval {
	iv, err := NewHalfOpenInterval(start, end)
	if err != nil {
		panic(err)
	}
	return iv
}

func TestHalfOpenInterval_Construction(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC)
	t1 := time.Date(2026, 11, 10, 1, 0, 0, 0, time.UTC)

	tests := [...]struct {
		start, end   time.Time
		wantErr      error
		name         string
		wantDuration time.Duration
	}{
		{
			name:         "valid_1h_interval",
			start:        t0,
			end:          t1,
			wantDuration: time.Hour,
		},
		{
			name:    "equal_bounds_rejected",
			start:   t0,
			end:     t0,
			wantErr: ErrInvalidInterval,
		},
		{
			name:    "inverted_bounds_rejected",
			start:   t1,
			end:     t0,
			wantErr: ErrInvalidInterval,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			iv, err := NewHalfOpenInterval(tc.start, tc.end)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("NewHalfOpenInterval() error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil {
				return
			}
			if !iv.Start.Equal(tc.start) || !iv.End.Equal(tc.end) {
				t.Fatalf("interval bounds mismatch: got [%v, %v), want [%v, %v)", iv.Start, iv.End, tc.start, tc.end)
			}
			if iv.End.Sub(iv.Start) != tc.wantDuration {
				t.Fatalf("expected duration %v, got %v", tc.wantDuration, iv.End.Sub(iv.Start))
			}
		})
	}
}

func TestHalfOpenInterval_Boundaries(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC)
	t1 := time.Date(2026, 11, 10, 1, 0, 0, 0, time.UTC)
	iv := mustNewHalfOpenInterval(t0, t1)

	tests := [...]struct {
		t        time.Time
		name     string
		expected bool
	}{
		{t: t0, name: "Exact Start (inclusive)", expected: true},
		{t: t0.Add(-time.Nanosecond), name: "1 nanosecond before Start", expected: false},
		{t: t1.Add(-time.Microsecond), name: "1 microsecond before End", expected: true},
		{t: t1.Add(-time.Nanosecond), name: "1 nanosecond before End", expected: true},
		{t: t1, name: "Exact End (exclusive)", expected: false},
		{t: t1.Add(time.Nanosecond), name: "1 nanosecond after End", expected: false},
		{t: t0.Add(30 * time.Minute), name: "Midpoint", expected: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := iv.Contains(tt.t)
			if got != tt.expected {
				t.Fatalf("Contains(%v) = %v, expected %v", tt.t, got, tt.expected)
			}
		})
	}
}

func TestHalfOpenInterval_TimezoneHandling(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC)
	t1 := time.Date(2026, 11, 10, 1, 0, 0, 0, time.UTC)
	iv := mustNewHalfOpenInterval(t0, t1)

	locEST := time.FixedZone("EST", -5*3600)
	locJST := time.FixedZone("JST", 9*3600)

	tests := [...]struct {
		query    time.Time
		name     string
		expected bool
	}{
		{
			name:     "equivalent_est_start_contained",
			query:    time.Date(2026, 11, 9, 19, 0, 0, 0, locEST),
			expected: true,
		},
		{
			name:     "equivalent_jst_end_excluded",
			query:    time.Date(2026, 11, 10, 10, 0, 0, 0, locJST),
			expected: false,
		},
		{
			name:     "equivalent_jst_inside_contained",
			query:    time.Date(2026, 11, 10, 9, 30, 0, 0, locJST),
			expected: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := iv.Contains(tc.query); got != tc.expected {
				t.Fatalf("Contains(%v) = %v, want %v", tc.query, got, tc.expected)
			}
		})
	}
}

func TestHalfOpenInterval_Watermark(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC)
	t1 := time.Date(2026, 11, 10, 1, 0, 0, 0, time.UTC)
	iv := mustNewHalfOpenInterval(t0, t1)

	tests := [...]struct {
		want  time.Time
		name  string
		grace time.Duration
	}{
		{
			name:  "zero_grace",
			grace: 0,
			want:  t1,
		},
		{
			name:  "fifteen_minute_grace",
			grace: 15 * time.Minute,
			want:  time.Date(2026, 11, 10, 1, 15, 0, 0, time.UTC),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			wm := iv.Watermark(tc.grace)
			if !wm.Equal(tc.want) {
				t.Fatalf("expected watermark %v, got %v", tc.want, wm)
			}
		})
	}
}

func TestValidateIngressTimestamp(t *testing.T) {
	t.Parallel()

	ingestTime := time.Date(2026, 11, 10, 12, 0, 0, 0, time.UTC)

	tests := [...]struct {
		eventTime   time.Time
		expectedErr error
		name        string
	}{
		{eventTime: ingestTime, name: "Exact match", expectedErr: nil},
		{eventTime: ingestTime.Add(5 * time.Second), name: "Future skew boundary (+5s)", expectedErr: nil},
		{eventTime: ingestTime.Add(5*time.Second + time.Microsecond), name: "Future skew exceeded by 1us", expectedErr: ErrFutureClockSkew},
		{eventTime: ingestTime.Add(10 * time.Second), name: "Future skew exceeded by 10s", expectedErr: ErrFutureClockSkew},
		{eventTime: ingestTime.Add(-30 * 24 * time.Hour), name: "Historical age boundary (-30d)", expectedErr: nil},
		{eventTime: ingestTime.Add(-30*24*time.Hour - time.Microsecond), name: "Historical age exceeded by 1us", expectedErr: ErrHistoricalStale},
		{eventTime: ingestTime.Add(-31 * 24 * time.Hour), name: "Historical age exceeded by 31d", expectedErr: ErrHistoricalStale},
		{eventTime: ingestTime.Add(-10 * time.Minute), name: "Within normal past window (-10m)", expectedErr: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := ValidateIngressTimestamp(tt.eventTime, ingestTime)
			if !errors.Is(err, tt.expectedErr) {
				t.Fatalf("expected err %v, got %v", tt.expectedErr, err)
			}
			if tt.expectedErr != nil {
				dErr, ok := errors.AsType[*Error](err)
				if !ok || dErr.Code != CodeClockSkew {
					t.Fatalf("expected *domain.Error with CodeClockSkew, got %T (%v)", err, err)
				}
			}
		})
	}
}

func TestAlignedWindowBounds_AndAdvance(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		input, wantStart, wantEnd time.Time
		wantErr                   error
		name                      string
		freq                      ResetFrequency
	}{
		{
			name:      "hourly_utc",
			input:     time.Date(2026, 11, 14, 15, 42, 30, 0, time.UTC),
			freq:      ResetFrequencyHourly,
			wantStart: time.Date(2026, 11, 14, 15, 0, 0, 0, time.UTC),
			wantEnd:   time.Date(2026, 11, 14, 16, 0, 0, 0, time.UTC),
		},
		{
			name:      "daily_non_utc_input",
			input:     time.Date(2026, 11, 14, 22, 30, 0, 0, time.FixedZone("EST", -5*3600)),
			freq:      ResetFrequencyDaily,
			wantStart: time.Date(2026, 11, 15, 0, 0, 0, 0, time.UTC),
			wantEnd:   time.Date(2026, 11, 16, 0, 0, 0, 0, time.UTC),
		},
		{
			name:      "weekly_sunday_iso_monday",
			input:     time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC),
			freq:      ResetFrequencyWeekly,
			wantStart: time.Date(2026, 11, 9, 0, 0, 0, 0, time.UTC),
			wantEnd:   time.Date(2026, 11, 16, 0, 0, 0, 0, time.UTC),
		},
		{
			name:      "monthly_leap_feb",
			input:     time.Date(2024, 2, 29, 23, 59, 59, 0, time.UTC),
			freq:      ResetFrequencyMonthly,
			wantStart: time.Date(2024, 2, 1, 0, 0, 0, 0, time.UTC),
			wantEnd:   time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC),
		},
		{
			name:    "none_rejected",
			input:   time.Date(2026, 11, 14, 0, 0, 0, 0, time.UTC),
			freq:    ResetFrequencyNone,
			wantErr: ErrInvalidResetFreq,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			iv, err := AlignedWindowBounds(tc.input, tc.freq)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("AlignedWindowBounds() error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil {
				return
			}
			if !iv.Start.Equal(tc.wantStart) || !iv.End.Equal(tc.wantEnd) {
				t.Fatalf("got [%v, %v), want [%v, %v)", iv.Start, iv.End, tc.wantStart, tc.wantEnd)
			}
			if !iv.Contains(tc.input) {
				t.Fatalf("interval [%v, %v) does not contain input %v", iv.Start, iv.End, tc.input)
			}
		})
	}

	closedEnd := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	farNow := time.Date(2026, 11, 14, 13, 22, 0, 0, time.UTC)
	jumped, err := AdvanceWindowBounds(closedEnd, farNow, ResetFrequencyDaily)
	if err != nil {
		t.Fatalf("AdvanceWindowBounds failed: %v", err)
	}
	wantStart := time.Date(2026, 11, 14, 0, 0, 0, 0, time.UTC)
	wantEnd := time.Date(2026, 11, 15, 0, 0, 0, 0, time.UTC)
	if !jumped.Start.Equal(wantStart) || !jumped.End.Equal(wantEnd) {
		t.Fatalf("AdvanceWindowBounds = [%v, %v), want [%v, %v)", jumped.Start, jumped.End, wantStart, wantEnd)
	}

	earlyJumped, err := AdvanceWindowBounds(wantEnd, wantStart, ResetFrequencyDaily)
	if err != nil {
		t.Fatalf("AdvanceWindowBounds(now < closedEnd) failed: %v", err)
	}
	if !earlyJumped.Start.Equal(wantEnd) {
		t.Fatalf("expected start >= closedEnd (%v), got %v", wantEnd, earlyJumped.Start)
	}

	unalignedEnd := time.Date(2026, 11, 14, 12, 15, 0, 0, time.UTC)
	unalignedJumped, err := AdvanceWindowBounds(unalignedEnd, farNow, ResetFrequencyDaily)
	if err != nil {
		t.Fatalf("AdvanceWindowBounds(unaligned) failed: %v", err)
	}
	if !unalignedJumped.Start.Equal(unalignedEnd) || !unalignedJumped.End.Equal(wantEnd) {
		t.Fatalf("unaligned AdvanceWindowBounds = [%v, %v), want [%v, %v)", unalignedJumped.Start, unalignedJumped.End, unalignedEnd, wantEnd)
	}

	if _, err := AdvanceWindowBounds(closedEnd, farNow, ResetFrequencyNone); !errors.Is(err, ErrInvalidResetFreq) {
		t.Fatalf("expected ErrInvalidResetFreq, got %v", err)
	}
}

func TestCanonicalWindowID(t *testing.T) {
	t.Parallel()

	ts := time.Date(2026, 11, 14, 0, 0, 0, 0, time.UTC)
	emptyID := CanonicalWindowID("   ", ts)
	if emptyID != "meter_20261114T000000Z" {
		t.Fatalf("unexpected empty CanonicalWindowID: %q", emptyID)
	}
	shortID := CanonicalWindowID("api.requests-v1", ts)
	if shortID != "api.requests-v1_20261114T000000Z" {
		t.Fatalf("unexpected short CanonicalWindowID: %q", shortID)
	}
	if err := ValidateIdentifier(shortID); err != nil {
		t.Fatalf("short CanonicalWindowID failed ValidateIdentifier: %v", err)
	}

	longMeter := "very-long-meter-identifier-with:bad/chars-" + "0123456789abcdef0123456789abcdef"
	longID := CanonicalWindowID(longMeter, ts)
	if len(longID) > maxIdentifierLength {
		t.Fatalf("CanonicalWindowID exceeded 64 chars: len=%d (%q)", len(longID), longID)
	}
	if err := ValidateIdentifier(longID); err != nil {
		t.Fatalf("long CanonicalWindowID failed ValidateIdentifier: %v (%q)", err, longID)
	}
	if again := CanonicalWindowID(longMeter, ts); again != longID {
		t.Fatalf("CanonicalWindowID not deterministic: %q vs %q", longID, again)
	}
}
