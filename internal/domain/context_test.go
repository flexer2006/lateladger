package domain

import (
	"context"
	"testing"
)

func TestIdempotencyKeyContext(t *testing.T) {
	t.Parallel()

	var nilCtx context.Context
	if key, ok := IdempotencyKeyFromContext(nilCtx); ok || key != "" {
		t.Fatalf("IdempotencyKeyFromContext(nil) = (%q, %v), want (\"\", false)", key, ok)
	}
	if got := WithIdempotencyKey(nilCtx, ""); got != nil {
		t.Fatalf("WithIdempotencyKey(nil, \"\") = %v, want nil", got)
	}
	fromNil := WithIdempotencyKey(nilCtx, "idem-from-nil")
	if key, ok := IdempotencyKeyFromContext(fromNil); !ok || key != "idem-from-nil" {
		t.Fatalf("IdempotencyKeyFromContext(fromNil) = (%q, %v), want (\"idem-from-nil\", true)", key, ok)
	}

	tests := [...]struct {
		name    string
		input   string
		wantKey string
		wantOK  bool
	}{
		{name: "empty_noop", input: "", wantKey: "", wantOK: false},
		{name: "whitespace_noop", input: "   \t\n ", wantKey: "", wantOK: false},
		{name: "exact_key", input: "idem-synth-001", wantKey: "idem-synth-001", wantOK: true},
		{name: "trimmed_key", input: "  idem-synth-002  ", wantKey: "idem-synth-002", wantOK: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := WithIdempotencyKey(t.Context(), tc.input)
			gotKey, gotOK := IdempotencyKeyFromContext(ctx)
			if gotKey != tc.wantKey || gotOK != tc.wantOK {
				t.Fatalf("IdempotencyKeyFromContext(WithIdempotencyKey(%q)) = (%q, %v), want (%q, %v)", tc.input, gotKey, gotOK, tc.wantKey, tc.wantOK)
			}
		})
	}
}
