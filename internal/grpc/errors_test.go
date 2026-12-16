package grpcservice_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/flexer2006/lateledger/internal/domain"
	grpcservice "github.com/flexer2006/lateledger/internal/grpc"
)

func TestToGRPCStatus(t *testing.T) {
	t.Parallel()

	domainCases := [...]struct {
		code         domain.ErrorCode
		expectedGRPC codes.Code
	}{
		{domain.CodeQuotaExceeded, codes.ResourceExhausted},
		{domain.CodeValidation, codes.InvalidArgument},
		{domain.CodeNotFound, codes.NotFound},
		{domain.CodeClockSkew, codes.InvalidArgument},
		{domain.CodeWindowClosed, codes.FailedPrecondition},
		{domain.CodeUnavailable, codes.Unavailable},
		{domain.CodeUnauthorizedTenant, codes.PermissionDenied},
		{domain.CodeTimeout, codes.DeadlineExceeded},
		{domain.CodeCanceled, codes.Canceled},
		{domain.CodeDuplicateEvent, codes.AlreadyExists},
		{domain.CodeSerializationFailed, codes.Aborted},
		{domain.CodeAccountInactive, codes.FailedPrecondition},
		{domain.CodeInternal, codes.Internal},
		{domain.ErrorCode("UNKNOWN_CUSTOM_CODE"), codes.Internal},
	}

	for _, tc := range domainCases {
		t.Run("domain_"+string(tc.code), func(t *testing.T) {
			t.Parallel()
			err := domain.NewError(tc.code, "test message")
			grpcErr := grpcservice.ToGRPCStatus(err)
			st, ok := status.FromError(grpcErr)
			if !ok {
				t.Fatalf("expected grpc status error")
			}
			if st.Code() != tc.expectedGRPC {
				t.Errorf("for code %s: got grpc code %v, expected %v", tc.code, st.Code(), tc.expectedGRPC)
			}
			if st.Message() != "test message" {
				t.Errorf("for code %s: got message %q, expected %q", tc.code, st.Message(), "test message")
			}
		})
	}

	nonDomainCases := [...]struct {
		err                          error
		name, wantMessage, forbidSub string
		wantCode                     codes.Code
		wantNil                      bool
	}{
		{
			name:    "nil_error",
			err:     nil,
			wantNil: true,
		},
		{
			name:        "domain_error_takes_precedence_and_sanitizes_wrapped_cause",
			err:         domain.WrapError(domain.CodeUnavailable, "admission service unavailable", fmt.Errorf("pg secret detail: %w", context.DeadlineExceeded)),
			wantCode:    codes.Unavailable,
			wantMessage: "admission service unavailable",
			forbidSub:   "pg secret detail",
		},
		{
			name:        "context_deadline_exceeded",
			err:         fmt.Errorf("sensitive sql query detail: %w", context.DeadlineExceeded),
			wantCode:    codes.DeadlineExceeded,
			wantMessage: "request deadline exceeded",
			forbidSub:   "sensitive sql query detail",
		},
		{
			name:        "context_canceled",
			err:         fmt.Errorf("sensitive conn detail: %w", context.Canceled),
			wantCode:    codes.Canceled,
			wantMessage: "request canceled",
			forbidSub:   "sensitive conn detail",
		},
		{
			name:        "unknown_error_falls_back_to_internal",
			err:         errors.New("unknown failure"),
			wantCode:    codes.Internal,
			wantMessage: "internal server error",
			forbidSub:   "unknown failure",
		},
		{
			name:        "typed_nil_domain_error_falls_back_to_internal",
			err:         (*domain.Error)(nil),
			wantCode:    codes.Internal,
			wantMessage: "internal server error",
		},
		{
			name:        "wrapped_typed_nil_domain_error_sanitizes_detail",
			err:         fmt.Errorf("secret detail: %w", (*domain.Error)(nil)),
			wantCode:    codes.Internal,
			wantMessage: "internal server error",
			forbidSub:   "secret detail",
		},
	}

	for _, tc := range nonDomainCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := grpcservice.ToGRPCStatus(tc.err)
			if tc.wantNil {
				if got != nil {
					t.Errorf("expected nil status for nil error, got %v", got)
				}
				return
			}
			st, ok := status.FromError(got)
			if !ok {
				t.Fatalf("expected grpc status error")
			}
			if st.Code() != tc.wantCode {
				t.Errorf("got code %v, want %v", st.Code(), tc.wantCode)
			}
			if st.Message() != tc.wantMessage {
				t.Errorf("got message %q, want %q", st.Message(), tc.wantMessage)
			}
			if tc.forbidSub != "" && strings.Contains(st.Message(), tc.forbidSub) {
				t.Errorf("message %q leaked forbidden detail %q", st.Message(), tc.forbidSub)
			}
		})
	}
}
