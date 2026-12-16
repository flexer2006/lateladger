package grpcservice

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	futureSkewCode = "f-time01-future-skew"
	staleAgeCode   = "f-time02-historical-stale"
)

func TestValidateClockSkew(t *testing.T) {
	t.Parallel()

	now := synthEpoch

	tests := [...]struct {
		eventTime           time.Time
		name, expectedError string
		expectedCode        codes.Code
	}{
		{
			name:         "exact_now_accepted",
			eventTime:    now,
			expectedCode: codes.OK,
		},
		{
			name:         "future_within_tolerance_accepted",
			eventTime:    now.Add(4 * time.Second),
			expectedCode: codes.OK,
		},
		{
			name:         "future_at_exact_5s_boundary_accepted",
			eventTime:    now.Add(MaxFutureSkew),
			expectedCode: codes.OK,
		},
		{
			name:          "future_1ns_past_5s_boundary_rejected",
			eventTime:     now.Add(MaxFutureSkew + time.Nanosecond),
			expectedCode:  codes.InvalidArgument,
			expectedError: futureSkewCode,
		},
		{
			name:         "past_within_tolerance_accepted",
			eventTime:    now.Add(-29 * 24 * time.Hour),
			expectedCode: codes.OK,
		},
		{
			name:         "past_at_exact_30d_boundary_accepted",
			eventTime:    now.Add(-MaxStaleAge),
			expectedCode: codes.OK,
		},
		{
			name:          "past_1ns_beyond_30d_boundary_rejected",
			eventTime:     now.Add(-MaxStaleAge - time.Nanosecond),
			expectedCode:  codes.InvalidArgument,
			expectedError: staleAgeCode,
		},
		{
			name:          "future_exceeding_tolerance_rejected",
			eventTime:     now.Add(6 * time.Second),
			expectedCode:  codes.InvalidArgument,
			expectedError: futureSkewCode,
		},
		{
			name:          "historical_exceeding_tolerance_rejected",
			eventTime:     now.Add(-31 * 24 * time.Hour),
			expectedCode:  codes.InvalidArgument,
			expectedError: staleAgeCode,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := ValidateClockSkew(tt.eventTime, now)
			if tt.expectedCode == codes.OK {
				if err != nil {
					t.Fatalf("expected OK, got error: %v", err)
				}
				return
			}

			if err == nil {
				t.Fatalf("expected error %v, got nil", tt.expectedCode)
			}

			st, ok := status.FromError(err)
			if !ok {
				t.Fatalf("expected gRPC status error, got: %v", err)
			}
			if st.Code() != tt.expectedCode {
				t.Errorf("code mismatch: expected %v, got %v", tt.expectedCode, st.Code())
			}
			if tt.expectedError != "" && !strings.Contains(st.Message(), tt.expectedError) {
				t.Errorf("expected error message to contain %q, got: %s", tt.expectedError, st.Message())
			}
		})
	}
}
