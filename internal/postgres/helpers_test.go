package postgres

import (
	"context"
	"testing"
	"uuid"
)

func WithTenantID(ctx context.Context, tenantID uuid.UUID) context.Context {
	return context.WithValue(ctx, tenantContextKey{}, tenantID)
}

func TestAnnotateSQLWithTraceParent_RejectsInvalidAndInjection_FARC014(t *testing.T) {
	t.Parallel()

	const baseSQL = "SELECT 1"
	const validTP = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

	tests := [...]struct {
		name string
		tp   string
		want string
	}{
		{
			name: "valid_w3c_traceparent",
			tp:   validTP,
			want: "/* traceparent='" + validTP + "' */ " + baseSQL,
		},
		{
			name: "empty_traceparent",
			tp:   "",
			want: baseSQL,
		},
		{
			name: "sql_injection_payload_rejected",
			tp:   validTP + "' */ DROP TABLE tenants; --",
			want: baseSQL,
		},
		{
			name: "invalid_version_ff_rejected",
			tp:   "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
			want: baseSQL,
		},
		{
			name: "all_zero_trace_id_rejected",
			tp:   "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
			want: baseSQL,
		},
		{
			name: "all_zero_span_id_rejected",
			tp:   "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
			want: baseSQL,
		},
		{
			name: "non_hex_characters_rejected",
			tp:   "00-4bf92f3577b34da6a3ce929d0e0e473z-00f067aa0ba902b7-01",
			want: baseSQL,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := annotateSQLWithTraceParent(baseSQL, tc.tp); got != tc.want {
				t.Errorf("annotateSQLWithTraceParent(%q) = %q, want %q", tc.tp, got, tc.want)
			}
		})
	}
}
