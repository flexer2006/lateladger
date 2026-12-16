package domain_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/flexer2006/lateledger/internal/domain"
)

func TestError_NewAndWrap(t *testing.T) {
	t.Parallel()

	baseErr := errors.New("underlying failure")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	tests := [...]struct {
		cause, err             error
		name, wantStr, wantMsg string
		wantCode               domain.ErrorCode
		wantCause              bool
	}{
		{
			name:      "new_without_cause",
			err:       domain.NewError(domain.CodeQuotaExceeded, "limit reached"),
			wantCode:  domain.CodeQuotaExceeded,
			wantMsg:   "limit reached",
			wantStr:   "[QUOTA_EXCEEDED] limit reached",
			wantCause: false,
		},
		{
			name:      "wrap_with_cause",
			err:       domain.WrapError(domain.CodeValidation, "invalid input", baseErr),
			cause:     baseErr,
			wantCode:  domain.CodeValidation,
			wantMsg:   "invalid input",
			wantStr:   "[VALIDATION] invalid input: underlying failure",
			wantCause: true,
		},
		{
			name:      "wrap_context_canceled",
			err:       domain.WrapError(domain.CodeCanceled, "request aborted", ctx.Err()),
			cause:     context.Canceled,
			wantCode:  domain.CodeCanceled,
			wantMsg:   "request aborted",
			wantStr:   "[CANCELED] request aborted: context canceled",
			wantCause: true,
		},
		{
			name:      "wrap_nil_cause",
			err:       domain.WrapError(domain.CodeInternal, "unexpected", nil),
			wantCode:  domain.CodeInternal,
			wantMsg:   "unexpected",
			wantStr:   "[INTERNAL] unexpected",
			wantCause: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if tc.err.Error() != tc.wantStr {
				t.Fatalf("got Error() = %q, want %q", tc.err.Error(), tc.wantStr)
			}

			dErr, ok := errors.AsType[*domain.Error](tc.err)
			if !ok {
				t.Fatalf("expected errors.AsType[*domain.Error] to succeed")
			}
			if dErr.Code != tc.wantCode {
				t.Fatalf("got Code = %q, want %q", dErr.Code, tc.wantCode)
			}
			if dErr.Message != tc.wantMsg {
				t.Fatalf("got Message = %q, want %q", dErr.Message, tc.wantMsg)
			}

			if tc.wantCause {
				if !errors.Is(tc.err, tc.cause) {
					t.Fatalf("expected errors.Is(err, %v) to be true", tc.cause)
				}
				if dErr.Unwrap() == nil {
					t.Fatalf("expected non-nil Unwrap()")
				}
			} else if dErr.Unwrap() != nil {
				t.Fatalf("expected nil Unwrap(), got %v", dErr.Unwrap())
			}
		})
	}
}

func TestError_AsType(t *testing.T) {
	t.Parallel()

	inner := domain.NewError(domain.CodeWindowClosed, "window already closed")
	wrapped := fmt.Errorf("outer context: %w", inner)
	plain := errors.New("plain error")

	tests := [...]struct {
		err      error
		name     string
		wantCode domain.ErrorCode
		wantOK   bool
	}{
		{
			name:     "direct_domain_error",
			err:      inner,
			wantCode: domain.CodeWindowClosed,
			wantOK:   true,
		},
		{
			name:     "fmt_wrapped_domain_error",
			err:      wrapped,
			wantCode: domain.CodeWindowClosed,
			wantOK:   true,
		},
		{
			name:   "non_domain_error",
			err:    plain,
			wantOK: false,
		},
		{
			name:   "nil_error",
			err:    nil,
			wantOK: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, ok := errors.AsType[*domain.Error](tc.err)
			if ok != tc.wantOK {
				t.Fatalf("got ok = %v, want %v", ok, tc.wantOK)
			}
			if tc.wantOK && got.Code != tc.wantCode {
				t.Fatalf("got Code = %q, want %q", got.Code, tc.wantCode)
			}
		})
	}
}

func TestError_AllCodes(t *testing.T) {
	t.Parallel()

	codes := [...]domain.ErrorCode{
		domain.CodeValidation,
		domain.CodeNotFound,
		domain.CodeQuotaExceeded,
		domain.CodeDuplicateEvent,
		domain.CodeWindowClosed,
		domain.CodeClockSkew,
		domain.CodeSerializationFailed,
		domain.CodeUnavailable,
		domain.CodeUnauthorizedTenant,
		domain.CodeTimeout,
		domain.CodeCanceled,
		domain.CodeInternal,
	}

	for _, code := range codes {
		t.Run(string(code), func(t *testing.T) {
			t.Parallel()

			err := domain.NewError(code, "msg")
			want := fmt.Sprintf("[%s] msg", code)
			if err.Error() != want {
				t.Fatalf("got %q, want %q", err.Error(), want)
			}
		})
	}
}

func TestError_TypedNil(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	tests := [...]struct {
		get  func() (*domain.Error, bool)
		name string
	}{
		{
			name: "direct_typed_nil",
			get: func() (*domain.Error, bool) {
				var typedNil *domain.Error
				return typedNil, true
			},
		},
		{
			name: "as_type_typed_nil",
			get: func() (*domain.Error, bool) {
				var err error = (*domain.Error)(nil)
				return errors.AsType[*domain.Error](err)
			},
		},
		{
			name: "wrapped_typed_nil",
			get: func() (*domain.Error, bool) {
				var err error = (*domain.Error)(nil)
				return errors.AsType[*domain.Error](fmt.Errorf("outer(%w): %w", ctx.Err(), err))
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, ok := tc.get()
			if !ok {
				t.Fatalf("expected typed nil resolution to succeed")
			}
			if got != nil {
				t.Fatalf("expected nil pointer, got %v", got)
			}
			if s := got.Error(); s != "<nil>" {
				t.Fatalf("got Error() = %q, want %q", s, "<nil>")
			}
			if u := got.Unwrap(); u != nil {
				t.Fatalf("got Unwrap() = %v, want nil", u)
			}
		})
	}
}
