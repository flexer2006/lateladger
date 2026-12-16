package closer

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
)

func TestCloser_SerializationConflictRetry_Success(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name                 string
		failCount, wantCalls int
	}{
		{name: "succeeds_after_single_conflict", failCount: 1, wantCalls: 2},
		{name: "succeeds_after_two_conflicts", failCount: 2, wantCalls: 3},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				repo := newMockCloserRepo()
				repo.setFail40001Count(tc.failCount)
				daemon := newTestDaemon(t, testConfig(), repo, ZeroLagChecker{})
				addPendingWindow(repo, "win-synth-retry", testSynthMeterID, testDefaultWatermark)

				snaps, err := daemon.EvaluateAndCloseWindows(t.Context(), testDefaultWatermark.Add(time.Minute))
				if err != nil {
					t.Fatalf("expected closure to succeed after retries, got error: %v", err)
				}
				if len(snaps) != 1 {
					t.Fatalf("expected 1 snapshot after retry success, got %d", len(snaps))
				}
				if gotCalls := repo.getCloseCalls(); gotCalls != tc.wantCalls {
					t.Fatalf("expected %d close calls, got %d", tc.wantCalls, gotCalls)
				}
			})
		})
	}
}

func TestCloser_SerializationConflictRetry_Exceeded(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name                             string
		maxRetries, failCount, wantCalls int
	}{
		{name: "max_retries_3_exhausted", maxRetries: 3, failCount: 10, wantCalls: 4},
		{name: "max_retries_1_exhausted", maxRetries: 1, failCount: 10, wantCalls: 2},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				repo := newMockCloserRepo()
				repo.setFail40001Count(tc.failCount)

				cfg := testConfig()
				cfg.MaxRetries = tc.maxRetries
				daemon := newTestDaemon(t, cfg, repo, ZeroLagChecker{})

				const windowID = "win-synth-retry-exceeded"
				addPendingWindow(repo, windowID, testSynthMeterID, testDefaultWatermark)

				snaps, err := daemon.EvaluateAndCloseWindows(t.Context(), testDefaultWatermark.Add(time.Minute))
				if err != nil {
					t.Fatalf("daemon evaluate should handle error gracefully without crashing, got: %v", err)
				}
				if len(snaps) != 0 {
					t.Fatalf("expected 0 snapshots on retry exhaustion, got %d", len(snaps))
				}
				if status := repo.windowStatus(windowID); status != domain.WindowStatePendingClose {
					t.Fatalf("expected window to stay PENDING_CLOSE on failure, got %s", status)
				}
				if gotCalls := repo.getCloseCalls(); gotCalls != tc.wantCalls {
					t.Fatalf("expected %d close calls, got %d", tc.wantCalls, gotCalls)
				}
			})
		})
	}
}

func TestCloser_NonRetryableError(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		err  error
		name string
	}{
		{name: "connection_refused", err: errors.New("database connection refused")},
		{name: "permission_denied", err: errors.New("permission denied for relation billing_windows")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			repo := newMockCloserRepo()
			repo.setNonRetryableErr(tc.err)
			daemon := newTestDaemon(t, testConfig(), repo, ZeroLagChecker{})
			addPendingWindow(repo, "win-synth-nonretryable", testSynthMeterID, testDefaultWatermark)

			snaps, err := daemon.EvaluateAndCloseWindows(t.Context(), testDefaultWatermark.Add(time.Minute))
			if err != nil {
				t.Fatalf("daemon evaluate should log and continue, got err: %v", err)
			}
			if len(snaps) != 0 {
				t.Fatalf("expected 0 snapshots, got %d", len(snaps))
			}
			if gotCalls := repo.getCloseCalls(); gotCalls != 1 {
				t.Fatalf("expected exactly 1 attempt on non-retryable error, got %d", gotCalls)
			}
		})
	}
}

func TestCloser_LagCheckerError(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		err  error
		name string
	}{
		{name: "cluster_unreachable", err: errors.New("kafka cluster unreachable")},
		{name: "context_deadline_exceeded", err: context.DeadlineExceeded},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			repo := newMockCloserRepo()
			lagChecker := new(mockLagChecker)
			lagChecker.setErr(tc.err)
			daemon := newTestDaemon(t, testConfig(), repo, lagChecker)

			const windowID = "win-synth-lag-err"
			addPendingWindow(repo, windowID, testSynthMeterID, testDefaultWatermark)

			snaps, err := daemon.EvaluateAndCloseWindows(t.Context(), testDefaultWatermark.Add(time.Minute))
			if err != nil {
				t.Fatalf("expected evaluate to handle lag error without failing cycle, got: %v", err)
			}
			if len(snaps) != 0 {
				t.Fatalf("expected 0 snapshots when lag check fails, got %d", len(snaps))
			}
			if status := repo.windowStatus(windowID); status != domain.WindowStatePendingClose {
				t.Fatalf("expected window to stay PENDING_CLOSE, got %s", status)
			}
		})
	}
}

func TestCloser_CloseWindowWithRetry_ErrorClassification(t *testing.T) {
	t.Parallel()

	pg40001 := new(pgconn.PgError{Code: postgres.SQLStateSerializationFailure})

	cases := [...]struct {
		err       error
		name      string
		wantRetry bool
	}{
		{name: "nil_error"},
		{name: "pg_error_40001", err: pg40001, wantRetry: true},
		{name: "wrapped_domain_error_40001", err: domain.WrapError(domain.CodeSerializationFailed, "tx conflict", pg40001), wantRetry: true},
		{name: "fmt_wrapped_40001", err: fmt.Errorf("retryable: %w", pg40001), wantRetry: true},
		{name: "pg_error_23505", err: new(pgconn.PgError{Code: postgres.SQLStateUniqueViolation})},
		{name: "generic_error_containing_40001_text", err: errors.New("generic error with 40001 in text")},
		{name: "typed_nil_pg_error", err: (*pgconn.PgError)(nil)},
		{name: "wrapped_typed_nil_pg_error", err: fmt.Errorf("retryable: %w", (*pgconn.PgError)(nil))},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				repo := new(retrySequenceRepo{err: tc.err})
				daemon := newTestDaemon(t, testConfig(), repo, ZeroLagChecker{})

				snaps, closeErr := daemon.CloseWindow(t.Context(), uuid.New(), "win-synth-classify")
				if tc.err == nil || tc.wantRetry {
					if closeErr != nil {
						t.Fatalf("expected success, got error: %v", closeErr)
					}
					if len(snaps) != 1 {
						t.Fatalf("expected 1 snapshot, got %d", len(snaps))
					}
				} else if closeErr == nil {
					t.Fatalf("expected non-retryable error to be returned, got nil")
				}

				wantCalls := int64(1)
				if tc.wantRetry {
					wantCalls = 2
				}
				if gotCalls := repo.getCalls(); gotCalls != wantCalls {
					t.Fatalf("got %d CloseWindowSerializable calls, want %d", gotCalls, wantCalls)
				}
			})
		})
	}
}
