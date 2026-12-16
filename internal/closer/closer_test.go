package closer

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/telemetry"
)

const testLagGaugeName = "lateledger_closer_window_closure_lag_seconds"

func gatherGaugeValue(t *testing.T, reg *prometheus.Registry, metricName string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("reg.Gather failed: %v", err)
	}
	for _, fam := range families {
		if fam.GetName() == metricName && len(fam.GetMetric()) > 0 {
			return fam.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatalf("metric %s not found", metricName)
	return 0
}

func startShutdownTestDaemon(t *testing.T, ctx context.Context) (*Daemon, *atomic.Int64, <-chan error) {
	t.Helper()
	repo := newMockCloserRepo()
	cfg := testConfig()
	cfg.PollInterval = testFastPollInterval

	evalCalls := new(atomic.Int64)
	repo.setOnGetExpired(func() {
		evalCalls.Add(1)
	})

	daemon := newTestDaemon(t, cfg, repo, ZeroLagChecker{})
	errCh := make(chan error, 1)
	go func() {
		errCh <- daemon.Start(ctx)
	}()
	t.Cleanup(func() { _ = daemon.Stop() })

	return daemon, evalCalls, errCh
}

func TestConfig_Validation(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		mutate  func(c *Config)
		name    string
		wantErr bool
	}{
		{name: "valid_default_config", mutate: func(_ *Config) {}},
		{name: "zero_poll_interval", mutate: func(c *Config) { c.PollInterval = 0 }, wantErr: true},
		{name: "zero_grace_period", mutate: func(c *Config) { c.GracePeriod = 0 }, wantErr: true},
		{name: "negative_max_retries", mutate: func(c *Config) { c.MaxRetries = -1 }, wantErr: true},
		{name: "zero_batch_size", mutate: func(c *Config) { c.BatchSize = 0 }, wantErr: true},
		{name: "negative_batch_size", mutate: func(c *Config) { c.BatchSize = -1 }, wantErr: true},
		{name: "zero_initial_retry_backoff", mutate: func(c *Config) { c.InitialRetryBackoff = 0 }, wantErr: true},
		{
			name:    "max_backoff_less_than_initial",
			mutate:  func(c *Config) { c.MaxRetryBackoff = c.InitialRetryBackoff - time.Millisecond },
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := DefaultConfig()
			tc.mutate(&cfg)
			err := cfg.Validate()
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() error = %v, wantErr = %v", err, tc.wantErr)
			}
		})
	}
}

func TestNewDaemon_NilRepo(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		repo    Repository
		name    string
		cfg     Config
		wantErr bool
	}{
		{name: "nil_repo", cfg: testConfig(), wantErr: true},
		{name: "invalid_config", cfg: Config{}, repo: newMockCloserRepo(), wantErr: true},
		{name: "valid_repo_and_defaults", cfg: testConfig(), repo: newMockCloserRepo()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d, err := NewDaemon(tc.cfg, tc.repo, nil, nil)
			if (err != nil) != tc.wantErr {
				t.Fatalf("NewDaemon error = %v, wantErr = %v", err, tc.wantErr)
			}
			if !tc.wantErr && d == nil {
				t.Fatal("expected non-nil Daemon")
			}
		})
	}
}

func TestCloser_WindowStateTransitions(t *testing.T) {
	t.Parallel()

	startTime := time.Date(2026, 11, 14, 10, 0, 0, 0, time.UTC)
	endTime := startTime.Add(time.Hour)
	watermarkTime := endTime.Add(DefaultGracePeriod)

	type evalStep struct {
		at         time.Time
		wantStatus domain.WindowState
		wantSnaps  int
	}

	cases := [...]struct {
		name          string
		initialStatus domain.WindowState
		steps         []evalStep
	}{
		{
			name:          "open_before_end_stays_open",
			initialStatus: domain.WindowStateOpen,
			steps:         []evalStep{{at: startTime.Add(59 * time.Minute), wantStatus: domain.WindowStateOpen}},
		},
		{
			name:          "open_at_end_transitions_to_pending_close",
			initialStatus: domain.WindowStateOpen,
			steps:         []evalStep{{at: endTime, wantStatus: domain.WindowStatePendingClose}},
		},
		{
			name:          "pending_close_before_watermark_stays_pending",
			initialStatus: domain.WindowStatePendingClose,
			steps:         []evalStep{{at: watermarkTime.Add(-time.Second), wantStatus: domain.WindowStatePendingClose}},
		},
		{
			name:          "full_lifecycle_progression",
			initialStatus: domain.WindowStateOpen,
			steps: []evalStep{
				{at: startTime.Add(59 * time.Minute), wantStatus: domain.WindowStateOpen},
				{at: endTime, wantStatus: domain.WindowStatePendingClose},
				{at: watermarkTime.Add(-time.Second), wantStatus: domain.WindowStatePendingClose},
				{at: watermarkTime, wantSnaps: 1, wantStatus: domain.WindowStateClosed},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			repo := newMockCloserRepo()
			daemon := newTestDaemon(t, testConfig(), repo, new(mockLagChecker))

			const windowID = "win-synth-transition"
			repo.addWindow(new(domain.BillingWindow{
				TenantID:           uuid.New(),
				WindowID:           windowID,
				MeterID:            testSynthMeterID,
				StartTime:          startTime,
				EndTime:            endTime,
				WatermarkTime:      watermarkTime,
				GracePeriodSeconds: testGraceSeconds,
				Status:             tc.initialStatus,
			}))

			for i, st := range tc.steps {
				snaps, evalErr := daemon.EvaluateAndCloseWindows(t.Context(), st.at)
				if evalErr != nil {
					t.Fatalf("step %d unexpected evaluation error: %v", i, evalErr)
				}
				if len(snaps) != st.wantSnaps {
					t.Fatalf("step %d expected %d snapshots, got %d", i, st.wantSnaps, len(snaps))
				}
				if got := repo.windowStatus(windowID); got != st.wantStatus {
					t.Fatalf("step %d expected status %s, got %s", i, st.wantStatus, got)
				}
			}
		})
	}
}

func TestCloser_WatermarkDelayRespect(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		evalAt           time.Time
		name, wantWindow string
		wantSnaps        int
	}{
		{
			name:   "one_microsecond_before_watermark",
			evalAt: testDefaultWatermark.Add(-time.Microsecond),
		},
		{
			name:       "exactly_at_watermark",
			evalAt:     testDefaultWatermark,
			wantSnaps:  1,
			wantWindow: "win-synth-watermark",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			repo := newMockCloserRepo()
			daemon := newTestDaemon(t, testConfig(), repo, ZeroLagChecker{})
			addPendingWindow(repo, "win-synth-watermark", testSynthMeterID, testDefaultWatermark)

			snaps, err := daemon.EvaluateAndCloseWindows(t.Context(), tc.evalAt)
			if err != nil {
				t.Fatalf("unexpected evaluation error: %v", err)
			}
			if len(snaps) != tc.wantSnaps {
				t.Fatalf("expected %d snapshots, got %d", tc.wantSnaps, len(snaps))
			}
			if tc.wantSnaps > 0 && snaps[0].WindowID != tc.wantWindow {
				t.Fatalf("expected snapshot for %s, got %s", tc.wantWindow, snaps[0].WindowID)
			}
		})
	}
}

func TestCloser_ConsumerLagBlocking(t *testing.T) {
	t.Parallel()

	evalTime := testDefaultWatermark.Add(5 * time.Minute)

	cases := [...]struct {
		name       string
		wantStatus domain.WindowState
		initialLag int64
		wantSnaps  int
		drainLag   bool
	}{
		{name: "nonzero_lag_blocks_closure", initialLag: 100, wantStatus: domain.WindowStatePendingClose},
		{name: "lag_drains_to_zero_allows_closure", initialLag: 100, drainLag: true, wantSnaps: 1, wantStatus: domain.WindowStateClosed},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			repo := newMockCloserRepo()
			lagChecker := new(mockLagChecker{lag: tc.initialLag})
			daemon := newTestDaemon(t, testConfig(), repo, lagChecker)

			const windowID = "win-synth-lag"
			addPendingWindow(repo, windowID, testSynthMeterID, testDefaultWatermark)

			snaps, err := daemon.EvaluateAndCloseWindows(t.Context(), evalTime)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.drainLag {
				if status := repo.windowStatus(windowID); len(snaps) != 0 || status != domain.WindowStatePendingClose {
					t.Fatalf("expected blocked closure while lag > 0, got snaps=%d status=%s", len(snaps), status)
				}
				lagChecker.setLag(0)
				snaps, err = daemon.EvaluateAndCloseWindows(t.Context(), evalTime)
				if err != nil {
					t.Fatalf("unexpected error after lag drain: %v", err)
				}
			}

			if len(snaps) != tc.wantSnaps {
				t.Fatalf("expected %d snapshots, got %d", tc.wantSnaps, len(snaps))
			}
			if status := repo.windowStatus(windowID); status != tc.wantStatus {
				t.Fatalf("expected window status %s, got %s", tc.wantStatus, status)
			}
		})
	}
}

func TestCloser_DeterministicMerkleSnapshot(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 14, 11, 30, 0, 0, time.UTC)
	expectedChecksum := domain.ComputeSnapshotChecksum([]domain.EventDigestItem{
		{EventID: "evt-synth-01", Amount: 100, EventTime: t0.Add(time.Minute)},
		{EventID: "evt-synth-02", Amount: 200, EventTime: t0.Add(2 * time.Minute)},
		{EventID: "evt-synth-03", Amount: 300, EventTime: t0.Add(3 * time.Minute)},
	})

	cases := [...]struct {
		name  string
		items []domain.EventDigestItem
	}{
		{
			name: "out_of_order_events",
			items: []domain.EventDigestItem{
				{EventID: "evt-synth-03", Amount: 300, EventTime: t0.Add(3 * time.Minute)},
				{EventID: "evt-synth-01", Amount: 100, EventTime: t0.Add(time.Minute)},
				{EventID: "evt-synth-02", Amount: 200, EventTime: t0.Add(2 * time.Minute)},
			},
		},
		{
			name: "ascending_order_events",
			items: []domain.EventDigestItem{
				{EventID: "evt-synth-01", Amount: 100, EventTime: t0.Add(time.Minute)},
				{EventID: "evt-synth-02", Amount: 200, EventTime: t0.Add(2 * time.Minute)},
				{EventID: "evt-synth-03", Amount: 300, EventTime: t0.Add(3 * time.Minute)},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			repo := newMockCloserRepo()
			daemon := newTestDaemon(t, testConfig(), repo, ZeroLagChecker{})

			const windowID = "win-synth-merkle"
			addPendingWindow(repo, windowID, testSynthMeterAltID, testDefaultWatermark)
			repo.addEvents(windowID, tc.items...)

			snaps, err := daemon.EvaluateAndCloseWindows(t.Context(), testDefaultWatermark.Add(time.Minute))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(snaps) != 1 {
				t.Fatalf("expected 1 snapshot, got %d", len(snaps))
			}

			snap := snaps[0]
			if snap.TotalAmount != 600 {
				t.Errorf("expected TotalAmount 600, got %d", snap.TotalAmount)
			}
			if snap.EventCount != 3 {
				t.Errorf("expected EventCount 3, got %d", snap.EventCount)
			}
			if snap.PayloadChecksum != expectedChecksum {
				t.Errorf("checksum mismatch: expected %s, got %s", expectedChecksum, snap.PayloadChecksum)
			}
		})
	}
}

func TestCloser_GracefulShutdown_ContextCancel(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name      string
		waitTicks int
		wantMin   int64
	}{
		{name: "cancel_after_initial_evaluation", wantMin: 1},
		{name: "cancel_after_periodic_tick", waitTicks: 1, wantMin: 2},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)

				_, evalCalls, errCh := startShutdownTestDaemon(t, ctx)

				synctest.Wait()
				if tc.waitTicks > 0 {
					synctest.Sleep(time.Duration(tc.waitTicks) * testFastPollInterval)
				}
				if got := evalCalls.Load(); got < tc.wantMin {
					t.Fatalf("expected at least %d evaluations before cancel, got %d", tc.wantMin, got)
				}

				cancel()
				synctest.Wait()

				if startErr := <-errCh; !errors.Is(startErr, context.Canceled) {
					t.Fatalf("expected context.Canceled, got: %v", startErr)
				}
			})
		})
	}
}

func TestCloser_GracefulShutdown_StopCall(t *testing.T) {
	t.Parallel()

	cases := [...]struct {
		name       string
		doubleStop bool
	}{
		{name: "single_stop_clean_exit"},
		{name: "idempotent_stop_call", doubleStop: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				daemon, evalCalls, errCh := startShutdownTestDaemon(t, t.Context())

				synctest.Wait()
				if evalCalls.Load() < 1 {
					t.Fatal("closer daemon did not execute initial evaluation")
				}

				stopErrCh := make(chan error, 1)
				go func() {
					stopErrCh <- daemon.Stop()
				}()

				synctest.Wait()

				if stopErr := <-stopErrCh; stopErr != nil {
					t.Fatalf("unexpected error from Stop(): %v", stopErr)
				}
				if startErr := <-errCh; startErr != nil {
					t.Fatalf("expected nil from Start() after Stop(), got: %v", startErr)
				}

				if tc.doubleStop {
					if stopErr := daemon.Stop(); stopErr != nil {
						t.Fatalf("unexpected error from second Stop(): %v", stopErr)
					}
				}
			})
		})
	}
}

func TestCloser_WindowClosureLagMetric(t *testing.T) {
	t.Parallel()

	repo := newMockCloserRepo()
	lagChecker := new(mockLagChecker{lag: 10})
	daemon := newTestDaemon(t, testConfig(), repo, lagChecker)

	reg := prometheus.NewRegistry()
	daemon.SetMetrics(telemetry.NewMetrics(reg))

	addPendingWindow(repo, "win-synth-lag-metric-01", testSynthMeterID, testDefaultWatermark)

	const expectedLag = 2 * time.Minute
	if _, evalErr := daemon.EvaluateAndCloseWindows(t.Context(), testDefaultWatermark.Add(expectedLag)); evalErr != nil {
		t.Fatalf("EvaluateAndCloseWindows failed: %v", evalErr)
	}
	if got := gatherGaugeValue(t, reg, testLagGaugeName); got != expectedLag.Seconds() {
		t.Fatalf("expected %s == %v, got %v", testLagGaugeName, expectedLag.Seconds(), got)
	}

	lagChecker.setLag(0)
	snaps, err := daemon.EvaluateAndCloseWindows(t.Context(), testDefaultWatermark.Add(expectedLag))
	if err != nil {
		t.Fatalf("EvaluateAndCloseWindows failed after drain: %v", err)
	}
	if len(snaps) != 1 {
		t.Fatalf("expected 1 closed snapshot, got %d", len(snaps))
	}

	if _, cleanErr := daemon.EvaluateAndCloseWindows(t.Context(), testDefaultWatermark.Add(expectedLag+time.Minute)); cleanErr != nil {
		t.Fatalf("EvaluateAndCloseWindows clean cycle failed: %v", cleanErr)
	}
	if got := gatherGaugeValue(t, reg, testLagGaugeName); got != 0 {
		t.Fatalf("expected %s reset to 0 after closing windows, got %v", testLagGaugeName, got)
	}
}

func gatherCounterValue(t *testing.T, reg *prometheus.Registry, metricName string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("reg.Gather failed: %v", err)
	}
	for _, fam := range families {
		if fam.GetName() == metricName && len(fam.GetMetric()) > 0 {
			return fam.GetMetric()[0].GetCounter().GetValue()
		}
	}
	return 0
}

func TestCloser_DrainLagHighMetricOn2xGracePeriod(t *testing.T) {
	t.Parallel()

	repo := newMockCloserRepo()
	lagChecker := new(mockLagChecker{lag: 50})
	daemon := newTestDaemon(t, testConfig(), repo, lagChecker)

	reg := prometheus.NewRegistry()
	daemon.SetMetrics(telemetry.NewMetrics(reg))

	const windowID = "win-synth-2x-grace"
	addPendingWindow(repo, windowID, testSynthMeterID, testDefaultWatermark)

	if _, err := daemon.EvaluateAndCloseWindows(t.Context(), testDefaultWatermark.Add(5*time.Minute)); err != nil {
		t.Fatalf("EvaluateAndCloseWindows before 2x grace failed: %v", err)
	}
	if got := gatherCounterValue(t, reg, "lateledger_window_drain_lag_high"); got != 0 {
		t.Fatalf("expected 0 drain lag high alerts before 2x grace period, got %v", got)
	}

	if _, err := daemon.EvaluateAndCloseWindows(t.Context(), testDefaultWatermark.Add(DefaultGracePeriod+time.Second)); err != nil {
		t.Fatalf("EvaluateAndCloseWindows after 2x grace failed: %v", err)
	}
	if got := gatherCounterValue(t, reg, "lateledger_window_drain_lag_high"); got != 1 {
		t.Fatalf("F-ARC-004 VIOLATION: expected lateledger_window_drain_lag_high == 1 after 2x grace period, got %v", got)
	}
	if status := repo.windowStatus(windowID); status != domain.WindowStatePendingClose {
		t.Fatalf("expected window to remain PENDING_CLOSE while lag > 0, got %s", status)
	}
}

func TestCloser_CloseWindow_PublicAPI(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	var nilDaemon *Daemon
	if _, err := nilDaemon.CloseWindow(t.Context(), tenantID, "win-1"); !errors.Is(err, errNilRepository) {
		t.Fatalf("expected errNilRepository on nil daemon, got %v", err)
	}
	if _, err := CloseWindow(t.Context(), newMockCloserRepo(), Config{}, tenantID, "win-1"); err == nil {
		t.Fatal("expected config validation error from CloseWindow")
	}
	if _, err := CloseWindow(t.Context(), nil, DefaultConfig(), tenantID, "win-1"); !errors.Is(err, errNilRepository) {
		t.Fatalf("expected errNilRepository, got %v", err)
	}
	if _, err := CloseWindow(t.Context(), newMockCloserRepo(), DefaultConfig(), uuid.Nil(), "win-1"); !errors.Is(err, errInvalidTenantID) {
		t.Fatalf("expected errInvalidTenantID, got %v", err)
	}
	if _, err := CloseWindow(t.Context(), newMockCloserRepo(), DefaultConfig(), tenantID, ""); !errors.Is(err, errEmptyWindowID) {
		t.Fatalf("expected errEmptyWindowID, got %v", err)
	}

	repo := newMockCloserRepo()
	repo.addWindow(new(domain.BillingWindow{
		TenantID:           tenantID,
		WindowID:           "win-direct-close",
		MeterID:            testSynthMeterID,
		StartTime:          testDefaultWatermark.Add(-2 * time.Hour),
		EndTime:            testDefaultWatermark.Add(-time.Hour),
		WatermarkTime:      testDefaultWatermark,
		GracePeriodSeconds: testGraceSeconds,
		Status:             domain.WindowStateOpen,
	}))
	repo.addEvents("win-direct-close", domain.EventDigestItem{
		EventID:   "evt-direct-1",
		Amount:    250,
		EventTime: testDefaultWatermark.Add(-90 * time.Minute),
	})

	snaps, err := CloseWindow(t.Context(), repo, testConfig(), tenantID, "win-direct-close")
	if err != nil {
		t.Fatalf("CloseWindow failed: %v", err)
	}
	if len(snaps) != 1 || snaps[0].TotalAmount != 250 {
		t.Fatalf("unexpected snapshots from CloseWindow: %+v", snaps)
	}
	if status := repo.windowStatus("win-direct-close"); status != domain.WindowStateClosed {
		t.Fatalf("expected CLOSED status, got %s", status)
	}
}

type emptySealMockRepo struct {
	*mockCloserRepo
}

func (e *emptySealMockRepo) CloseWindowSerializable(ctx context.Context, tenantID uuid.UUID, windowID string) ([]*domain.WindowSnapshot, error) {
	if _, err := e.mockCloserRepo.CloseWindowSerializable(ctx, tenantID, windowID); err != nil {
		return nil, err
	}
	return nil, nil
}

func TestCloser_EmptyWindowSealReturnsEmptySnapshots(t *testing.T) {
	t.Parallel()

	repo := new(emptySealMockRepo{mockCloserRepo: newMockCloserRepo()})
	daemon := newTestDaemon(t, testConfig(), repo, ZeroLagChecker{})
	reg := prometheus.NewRegistry()
	daemon.SetMetrics(telemetry.NewMetrics(reg))

	const windowID = "win-empty-seal-01"
	addPendingWindow(repo.mockCloserRepo, windowID, testSynthMeterID, testDefaultWatermark)

	snaps, err := daemon.EvaluateAndCloseWindows(t.Context(), testDefaultWatermark.Add(time.Minute))
	if err != nil {
		t.Fatalf("EvaluateAndCloseWindows failed: %v", err)
	}
	if len(snaps) != 0 {
		t.Fatalf("F-ARC-011 VIOLATION: expected 0 snapshots for empty sealed window, got %d", len(snaps))
	}
	if status := repo.windowStatus(windowID); status != domain.WindowStateClosed {
		t.Fatalf("expected empty window status CLOSED, got %s", status)
	}
	if closed := gatherCounterValue(t, reg, "lateledger_closer_windows_closed_total"); closed != 1 {
		t.Fatalf("expected windows_closed_total == 1, got %v", closed)
	}
}
