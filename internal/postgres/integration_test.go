//go:build integration

package postgres_test

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/trace"

	"github.com/flexer2006/lateledger/internal/config"
	"github.com/flexer2006/lateledger/internal/domain"
	"github.com/flexer2006/lateledger/internal/postgres"
	"github.com/flexer2006/lateledger/migrations"
	"github.com/flexer2006/lateledger/tests/testutil"
)

var (
	//go:embed testdata/sql/create_database.sql
	testCreateDatabaseSQL string

	//go:embed testdata/sql/drop_database.sql
	testDropDatabaseSQL string

	//go:embed testdata/sql/terminate_db_backends.sql
	testTerminateDBBackendsSQL string

	//go:embed testdata/sql/insert_test_account.sql
	testInsertAccountSQL string

	//go:embed testdata/sql/insert_test_meter.sql
	testInsertMeterSQL string

	//go:embed testdata/sql/count_schema_migrations.sql
	testCountSchemaMigrationsSQL string

	//go:embed testdata/sql/role_exists.sql
	testRoleExistsSQL string

	//go:embed testdata/sql/has_active_tenants_exec_privilege.sql
	testHasActiveTenantsExecPrivilegeSQL string

	//go:embed testdata/sql/get_session_context.sql
	testGetSessionContextSQL string

	//go:embed testdata/sql/get_session_context_coalesced.sql
	testGetSessionContextCoalescedSQL string

	//go:embed testdata/sql/get_window_seal_fields.sql
	testGetWindowSealFieldsSQL string

	//go:embed testdata/sql/sum_window_snapshots_total.sql
	testSumWindowSnapshotsTotalSQL string

	//go:embed testdata/sql/lock_billing_window_for_update.sql
	testLockBillingWindowForUpdateSQL string

	//go:embed testdata/sql/mark_billing_window_closed.sql
	testMarkBillingWindowClosedSQL string

	//go:embed testdata/sql/count_usage_events_by_window.sql
	testCountUsageEventsByWindowSQL string

	//go:embed testdata/sql/update_account_status.sql
	testUpdateAccountStatusSQL string

	//go:embed testdata/sql/set_local_role.sql
	testSetLocalRoleSQL string

	//go:embed testdata/sql/count_usage_events_by_tenant.sql
	testCountUsageEventsByTenantSQL string

	//go:embed testdata/sql/insert_forbidden_tenant.sql
	testInsertForbiddenTenantSQL string

	//go:embed testdata/sql/delete_usage_events.sql
	testDeleteUsageEventsSQL string

	//go:embed testdata/sql/update_usage_events_amount.sql
	testUpdateUsageEventsAmountSQL string

	//go:embed testdata/sql/delete_window_seals.sql
	testDeleteWindowSealsSQL string

	//go:embed testdata/sql/update_tenant_status.sql
	testUpdateTenantStatusSQL string

	//go:embed sql/insert_window_snapshot.sql
	testInsertWindowSnapshotSQL string

	integDBSeq atomic.Int64
)

func formatIdentSQL(tmpl, ident string) string {
	return fmt.Sprintf(strings.TrimSpace(tmpl), pgx.Identifier{ident}.Sanitize())
}

func resolveIsolatedDSNs(t *testing.T, dbName string) (string, string) {
	t.Helper()
	baseURL := os.Getenv("LATELEDGER_TEST_ADMIN_URL")
	if baseURL == "" {
		baseURL = testutil.ResolvePostgresURL()
	}
	u, err := url.Parse(baseURL)
	if err != nil {
		t.Fatalf("parse resolved postgres URL: %v", err)
	}
	adminU := u.Clone()
	adminU.Path = "/postgres"
	targetU := u.Clone()
	targetU.Path = "/" + dbName
	return adminU.String(), targetU.String()
}

func setupIsolatedPostgres(t *testing.T) (*pgxpool.Pool, *postgres.Repo) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	dbName := fmt.Sprintf("lateledger_pg_test_%d_%d", os.Getpid(), integDBSeq.Add(1))
	adminDSN, targetDSN := resolveIsolatedDSNs(t, dbName)

	adminPool, err := pgxpool.New(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect admin pool: %v", err)
	}

	createDBSQL := formatIdentSQL(testCreateDatabaseSQL, dbName)
	dropDBSQL := formatIdentSQL(testDropDatabaseSQL, dbName)

	if _, createErr := adminPool.Exec(ctx, createDBSQL); createErr != nil {
		adminPool.Close()
		t.Fatalf("create isolated test db %s: %v", dbName, createErr)
	}

	cfg := new(config.Config{
		Database: config.DatabaseConfig{
			MigrationURL: targetDSN,
			URL:          targetDSN,
		},
	})
	if migErr := postgres.RunMigrationsFromConfig(ctx, cfg); migErr != nil {
		_, _ = adminPool.Exec(ctx, dropDBSQL)
		adminPool.Close()
		t.Fatalf("RunMigrationsFromConfig failed: %v", migErr)
	}

	pool, err := pgxpool.New(ctx, targetDSN)
	if err != nil {
		_, _ = adminPool.Exec(ctx, dropDBSQL)
		adminPool.Close()
		t.Fatalf("connect target pool: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		cleanCtx, cleanCancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
		defer cleanCancel()
		_, _ = adminPool.Exec(cleanCtx, testTerminateDBBackendsSQL, dbName)
		_, _ = adminPool.Exec(cleanCtx, dropDBSQL)
		adminPool.Close()
		testutil.CloseSharedFixtures()
	})
	return pool, postgres.NewRepository(pool)
}

func seedWindowFixture(ctx context.Context, t *testing.T, repo *postgres.Repo, suffix string) (uuid.UUID, string, string, string) {
	t.Helper()
	tenantID := uuid.New()
	accountID := "acc-" + suffix
	meterID := "meter-" + suffix
	windowID := "win-" + suffix

	if err := repo.CreateTenant(ctx, new(domain.Tenant{
		TenantID:  tenantID,
		Name:      "Tenant " + suffix,
		Status:    domain.TenantStatusActive,
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
	})); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}

	err := repo.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		if _, accErr := tx.Exec(ctx, testInsertAccountSQL, tenantID, accountID, "Account "+suffix); accErr != nil {
			return accErr
		}
		if _, mErr := tx.Exec(ctx, testInsertMeterSQL, tenantID, meterID, "Meter "+suffix, false, int64(0)); mErr != nil {
			return mErr
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed account/meter: %v", err)
	}

	start := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	if err := repo.CreateBillingWindow(ctx, new(domain.BillingWindow{
		TenantID:           tenantID,
		WindowID:           windowID,
		MeterID:            meterID,
		StartTime:          start,
		EndTime:            end,
		WatermarkTime:      end.Add(15 * time.Minute),
		GracePeriodSeconds: 900,
		Status:             domain.WindowStateOpen,
		CreatedAt:          start,
	})); err != nil {
		t.Fatalf("CreateBillingWindow: %v", err)
	}
	return tenantID, accountID, meterID, windowID
}

func TestIntegration_Migrations_FSEC002(t *testing.T) {
	pool, _ := setupIsolatedPostgres(t)
	ctx := t.Context()

	if err := postgres.MigrateAll(ctx, pool); err != nil {
		t.Fatalf("second MigrateAll run failed: %v", err)
	}

	var migCount int
	if err := pool.QueryRow(ctx, testCountSchemaMigrationsSQL).Scan(&migCount); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	if migCount != 1 {
		t.Fatalf("expected 1 schema_migrations row, got %d", migCount)
	}

	for _, roleName := range [...]string{"lateledger_ingest", "lateledger_consumer", "lateledger_closer", "lateledger_reader", "lateledger_app_role"} {
		var exists bool
		if err := pool.QueryRow(ctx, testRoleExistsSQL, roleName).Scan(&exists); err != nil {
			t.Fatalf("check role %s: %v", roleName, err)
		}
		if !exists {
			t.Fatalf("expected role %s to exist", roleName)
		}
	}

	var canPublicExec bool
	if err := pool.QueryRow(ctx, testHasActiveTenantsExecPrivilegeSQL, "public").Scan(&canPublicExec); err != nil {
		t.Fatalf("check public execute privilege: %v", err)
	}
	if canPublicExec {
		t.Fatal("expected fn_get_active_tenants() EXECUTE to be revoked from public")
	}

	for _, deniedRole := range [...]string{"lateledger_reader", "lateledger_consumer"} {
		var canExec bool
		if err := pool.QueryRow(ctx, testHasActiveTenantsExecPrivilegeSQL, deniedRole).Scan(&canExec); err != nil {
			t.Fatalf("check %s execute privilege: %v", deniedRole, err)
		}
		if canExec {
			t.Fatalf("expected %s NOT to have EXECUTE on fn_get_active_tenants()", deniedRole)
		}
	}
	for _, allowedRole := range [...]string{"lateledger_closer", "lateledger_ingest"} {
		var canExec bool
		if err := pool.QueryRow(ctx, testHasActiveTenantsExecPrivilegeSQL, allowedRole).Scan(&canExec); err != nil {
			t.Fatalf("check %s execute privilege: %v", allowedRole, err)
		}
		if !canExec {
			t.Fatalf("expected %s to have EXECUTE on fn_get_active_tenants()", allowedRole)
		}
	}

	if _, err := pool.Exec(ctx, migrations.InitialSchemaDownSQL); err != nil {
		t.Fatalf("InitialSchemaDownSQL failed: %v", err)
	}
	if err := postgres.MigrateAll(ctx, pool); err != nil {
		t.Fatalf("MigrateAll after InitialSchemaDownSQL failed: %v", err)
	}
	if err := pool.QueryRow(ctx, testCountSchemaMigrationsSQL).Scan(&migCount); err != nil {
		t.Fatalf("count schema_migrations after down-up: %v", err)
	}
	if migCount != 1 {
		t.Fatalf("expected 1 schema_migrations row after down-up, got %d", migCount)
	}
}

func TestIntegration_BindTxSessionContext_FFUN003(t *testing.T) {
	pool, repo := setupIsolatedPostgres(t)
	ctx := t.Context()
	tenantID := uuid.New()
	traceparent := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

	tx, err := repo.BeginSerializableTx(ctx)
	if err != nil {
		t.Fatalf("BeginSerializableTx: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if bindErr := repo.BindTxSessionContext(ctx, tx, tenantID, traceparent); bindErr != nil {
		t.Fatalf("BindTxSessionContext: %v", bindErr)
	}

	var gotTenant, gotTrace string
	if scanErr := tx.QueryRow(ctx, testGetSessionContextSQL).Scan(&gotTenant, &gotTrace); scanErr != nil {
		t.Fatalf("read settings in tx: %v", scanErr)
	}
	if gotTenant != tenantID.String() || gotTrace != traceparent {
		t.Fatalf("got (%q, %q), want (%q, %q)", gotTenant, gotTrace, tenantID.String(), traceparent)
	}
	if commitErr := tx.Commit(ctx); commitErr != nil {
		t.Fatalf("commit tx: %v", commitErr)
	}

	var leakedTenant, leakedTrace string
	if scanErr := pool.QueryRow(ctx, testGetSessionContextCoalescedSQL).Scan(&leakedTenant, &leakedTrace); scanErr != nil {
		t.Fatalf("read settings after commit: %v", scanErr)
	}
	if leakedTenant != "" || leakedTrace != "" {
		t.Fatalf("expected session settings cleared post-commit, got (%q, %q)", leakedTenant, leakedTrace)
	}
}

func TestIntegration_EmptyWindowSeal_FARC011(t *testing.T) {
	_, repo := setupIsolatedPostgres(t)
	ctx := t.Context()
	tenantID, _, meterID, windowID := seedWindowFixture(ctx, t, repo, "emptyseal")

	snaps, err := repo.CloseWindowSerializable(ctx, tenantID, windowID)
	if err != nil {
		t.Fatalf("CloseWindowSerializable: %v", err)
	}
	if len(snaps) != 0 {
		t.Fatalf("expected 0 snapshots for empty window, got %d", len(snaps))
	}

	var gotMeter, gotSeal string
	var gotCount, gotUnits int64
	err = repo.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, testGetWindowSealFieldsSQL, tenantID, windowID).Scan(&gotMeter, &gotCount, &gotUnits, &gotSeal)
	})
	if err != nil {
		t.Fatalf("query window_seals: %v", err)
	}
	if gotMeter != meterID || gotCount != 0 || gotUnits != 0 || gotSeal != domain.ComputeSnapshotChecksum(nil) {
		t.Fatalf("unexpected window_seals row: meter=%s count=%d units=%d seal=%s", gotMeter, gotCount, gotUnits, gotSeal)
	}
}

func TestIntegration_ConcurrentWindowCloseVsConsumerInsert_FFIN002(t *testing.T) {
	_, repo := setupIsolatedPostgres(t)
	ctx := t.Context()

	t.Run("interleaving_consumer_share_lock_first", func(t *testing.T) {
		tenantID, accountID, meterID, windowID := seedWindowFixture(ctx, t, repo, "sharefirst")

		tx, err := repo.BeginSerializableTx(ctx)
		if err != nil {
			t.Fatalf("BeginSerializableTx: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()

		if bindErr := repo.BindTxSessionContext(ctx, tx, tenantID, ""); bindErr != nil {
			t.Fatalf("BindTxSessionContext: %v", bindErr)
		}
		win, err := repo.GetWindowByIDForShareTx(ctx, tx, tenantID, windowID)
		if err != nil || win.Status != domain.WindowStateOpen {
			t.Fatalf("GetWindowByIDForShareTx: win=%v err=%v", win, err)
		}

		closerDone := make(chan error, 1)
		go func() {
			_, cErr := repo.CloseWindowSerializable(ctx, tenantID, windowID)
			closerDone <- cErr
		}()

		time.Sleep(100 * time.Millisecond)

		inserted, insErr := repo.InsertUsageEvent(ctx, tx, new(domain.UsageEvent{
			TenantID:       tenantID,
			EventID:        "evt-share-first",
			AccountID:      accountID,
			MeterID:        meterID,
			Amount:         42,
			IdempotencyKey: "idem-share-first",
			EventTime:      win.StartTime.Add(5 * time.Minute),
			ArrivalTime:    win.StartTime.Add(6 * time.Minute),
			TargetWindowID: windowID,
			Status:         domain.UsageEventStatusAccepted,
		}))
		if insErr != nil {
			t.Fatalf("InsertUsageEvent: %v", insErr)
		}
		if !inserted {
			t.Fatal("expected event inserted")
		}
		if commitErr := tx.Commit(ctx); commitErr != nil {
			t.Fatalf("consumer commit: %v", commitErr)
		}

		closeErr := <-closerDone
		if closeErr != nil {
			if !postgres.IsSerializationConflict(closeErr) {
				t.Fatalf("expected nil or ErrSerializationConflict from closer, got %v", closeErr)
			}
			snaps, retryErr := repo.CloseWindowSerializable(ctx, tenantID, windowID)
			if retryErr != nil {
				t.Fatalf("closer retry failed: %v", retryErr)
			}
			if len(snaps) != 1 || snaps[0].TotalAmount != 42 {
				t.Fatalf("expected snapshot TotalAmount=42 after retry, got %+v", snaps)
			}
			return
		}

		var snapTotal int64
		if qErr := repo.WithTenantTx(ctx, tenantID, func(qtx pgx.Tx) error {
			return qtx.QueryRow(ctx, testSumWindowSnapshotsTotalSQL, tenantID, windowID).Scan(&snapTotal)
		}); qErr != nil {
			t.Fatalf("query snapshot total: %v", qErr)
		}
		if snapTotal != 42 {
			t.Fatalf("PHANTOM LOSS: event committed to window %s but snapshot total=%d != 42", windowID, snapTotal)
		}
	})

	t.Run("interleaving_closer_for_update_first", func(t *testing.T) {
		tenantID, accountID, meterID, windowID := seedWindowFixture(ctx, t, repo, "closerfirst")

		closeTx, err := repo.BeginSerializableTx(ctx)
		if err != nil {
			t.Fatalf("BeginSerializableTx closer: %v", err)
		}
		defer func() { _ = closeTx.Rollback(ctx) }()

		if bindErr := repo.BindTxSessionContext(ctx, closeTx, tenantID, ""); bindErr != nil {
			t.Fatalf("BindTxSessionContext closer: %v", bindErr)
		}
		var lockedStatus string
		if lockErr := closeTx.QueryRow(ctx, testLockBillingWindowForUpdateSQL, tenantID, windowID).Scan(&lockedStatus); lockErr != nil {
			t.Fatalf("closer FOR UPDATE: %v", lockErr)
		}

		consumerDone := make(chan error, 1)
		go func() {
			cTx, cErr := repo.BeginSerializableTx(ctx)
			if cErr != nil {
				consumerDone <- cErr
				return
			}
			defer func() { _ = cTx.Rollback(ctx) }()
			if bErr := repo.BindTxSessionContext(ctx, cTx, tenantID, ""); bErr != nil {
				consumerDone <- bErr
				return
			}
			w, wErr := repo.GetWindowByIDForShareTx(ctx, cTx, tenantID, windowID)
			if wErr != nil {
				consumerDone <- wErr
				return
			}
			if w.Status == domain.WindowStateClosed || w.Status == domain.WindowStateArchived {
				consumerDone <- postgres.ErrWindowClosed
				return
			}
			_, iErr := repo.InsertUsageEvent(ctx, cTx, new(domain.UsageEvent{
				TenantID:       tenantID,
				EventID:        "evt-closer-first",
				AccountID:      accountID,
				MeterID:        meterID,
				Amount:         77,
				IdempotencyKey: "idem-closer-first",
				EventTime:      w.StartTime.Add(5 * time.Minute),
				ArrivalTime:    w.StartTime.Add(6 * time.Minute),
				TargetWindowID: windowID,
				Status:         domain.UsageEventStatusAccepted,
			}))
			if iErr != nil {
				consumerDone <- iErr
				return
			}
			consumerDone <- cTx.Commit(ctx)
		}()

		time.Sleep(100 * time.Millisecond)

		if _, updErr := closeTx.Exec(ctx, testMarkBillingWindowClosedSQL, tenantID, windowID); updErr != nil {
			t.Fatalf("closer mark closed: %v", updErr)
		}
		if commitErr := closeTx.Commit(ctx); commitErr != nil {
			t.Fatalf("closer commit: %v", commitErr)
		}

		cErr := <-consumerDone
		if cErr == nil {
			t.Fatal("expected consumer insert into concurrently closing window to fail or observe CLOSED, got nil")
		}
		if !errors.Is(cErr, postgres.ErrWindowClosed) && !postgres.IsWindowClosedError(cErr) && !postgres.IsSerializationConflict(cErr) {
			t.Fatalf("expected ErrWindowClosed or ErrSerializationConflict, got: %v", cErr)
		}

		var evCount int
		if qErr := repo.WithTenantTx(ctx, tenantID, func(qtx pgx.Tx) error {
			return qtx.QueryRow(ctx, testCountUsageEventsByWindowSQL, tenantID, windowID).Scan(&evCount)
		}); qErr != nil {
			t.Fatalf("count usage_events: %v", qErr)
		}
		if evCount != 0 {
			t.Fatalf("expected 0 unbilled events in closed window %s, got %d", windowID, evCount)
		}
	})
}

func TestIntegration_Wave2_WindowProvisionAndMeterIsolation(t *testing.T) {
	_, repo := setupIsolatedPostgres(t)
	ctx := t.Context()
	tenantID, _, meterA, windowID := seedWindowFixture(ctx, t, repo, "meterscope")
	meterB := "meter-b"

	if err := repo.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		_, mErr := tx.Exec(ctx, testInsertMeterSQL, tenantID, meterB, "Meter B", true, int64(-1000))
		return mErr
	}); err != nil {
		t.Fatalf("insert meterB: %v", err)
	}

	eventTime := time.Date(2026, 1, 1, 10, 15, 0, 0, time.UTC)
	if _, err := repo.GetActiveWindow(ctx, tenantID, meterB, eventTime); !errors.Is(err, postgres.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for meterB GetActiveWindow, got %v", err)
	}
	winA, err := repo.GetActiveWindow(ctx, tenantID, meterA, eventTime)
	if err != nil || winA.WindowID != windowID {
		t.Fatalf("expected window %s for meterA, got win=%v err=%v", windowID, winA, err)
	}

	err = repo.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		_, rErr := repo.ResolveWindowForEventTx(ctx, tx, tenantID, meterB, eventTime)
		return rErr
	})
	if !errors.Is(err, postgres.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for meterB ResolveWindowForEventTx (no fallback), got %v", err)
	}

	if _, closeErr := repo.CloseWindowSerializable(ctx, tenantID, windowID); closeErr != nil {
		t.Fatalf("close windowA: %v", closeErr)
	}
	closedWin, err := repo.GetBillingWindow(ctx, tenantID, windowID)
	if err != nil {
		t.Fatalf("GetBillingWindow: %v", err)
	}

	farNow := closedWin.EndTime.Add(200 * time.Hour)
	var effWin *domain.BillingWindow
	err = repo.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		var eErr error
		effWin, eErr = repo.EnsureEffectiveOpenWindowTx(ctx, tx, closedWin, farNow)
		return eErr
	})
	if err != nil {
		t.Fatalf("EnsureEffectiveOpenWindowTx >200h jump failed: %v", err)
	}
	if !effWin.StartTime.Equal(farNow.Truncate(time.Hour)) || effWin.Status != domain.WindowStateOpen {
		t.Fatalf("unexpected effective window %+v for now=%v", effWin, farNow)
	}

	var ensured *domain.BillingWindow
	err = repo.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		iv, ivErr := domain.AlignedWindowBounds(farNow, domain.ResetFrequencyHourly)
		if ivErr != nil {
			return ivErr
		}
		var oErr error
		ensured, oErr = repo.EnsureOpenWindowTx(ctx, tx, tenantID, meterB, iv.Start, iv.End, iv.Watermark(15*time.Minute), 900)
		return oErr
	})
	if err != nil || ensured.MeterID != meterB || ensured.Status != domain.WindowStateOpen {
		t.Fatalf("EnsureOpenWindowTx failed: win=%+v err=%v", ensured, err)
	}
}

func TestIntegration_Wave2_QuotaOutboxSettlementAndReplay(t *testing.T) {
	_, repo := setupIsolatedPostgres(t)
	ctx := t.Context()
	tenantID, accountID, meterID, windowID := seedWindowFixture(ctx, t, repo, "outbox")

	qb, epoch, err := repo.TopUpQuota(ctx, tenantID, accountID, meterID, 500)
	if err != nil {
		t.Fatalf("TopUpQuota: %v", err)
	}
	if qb.AllocatedAmount != 500 || qb.RemainingAmount != 500 || epoch < 2 {
		t.Fatalf("unexpected TopUpQuota result: qb=%+v epoch=%d", qb, epoch)
	}

	gotQB, gotEpoch, err := repo.GetAccountBalance(ctx, tenantID, accountID, meterID)
	if err != nil || gotQB.RemainingAmount != 500 || gotEpoch != epoch {
		t.Fatalf("GetAccountBalance mismatch: qb=%+v epoch=%d err=%v", gotQB, gotEpoch, err)
	}

	entries, err := repo.ClaimPendingInvalidations(ctx, 10)
	if err != nil || len(entries) != 1 {
		t.Fatalf("ClaimPendingInvalidations expected 1 entry, got %d err=%v", len(entries), err)
	}
	if recErr := repo.RecordInvalidationFailure(ctx, tenantID, entries[0].OutboxID, "redis timeout"); recErr != nil {
		t.Fatalf("RecordInvalidationFailure: %v", recErr)
	}
	if markErr := repo.MarkInvalidationProcessed(ctx, tenantID, entries[0].OutboxID); markErr != nil {
		t.Fatalf("MarkInvalidationProcessed: %v", markErr)
	}
	entriesAfter, err := repo.ClaimPendingInvalidations(ctx, 10)
	if err != nil || len(entriesAfter) != 0 {
		t.Fatalf("expected 0 pending invalidations after mark, got %d err=%v", len(entriesAfter), err)
	}

	idemKey := "idem-fallback-01"
	admitCtx := postgres.WithIdempotencyKey(ctx, idemKey)
	admRes, err := repo.PessimisticAdmit(admitCtx, tenantID, accountID, meterID, 120)
	if err != nil || !admRes.Admitted || admRes.Remaining != 380 {
		t.Fatalf("PessimisticAdmit failed: res=%+v err=%v", admRes, err)
	}

	stateBeforeWAL, err := repo.LookupIdempotencyState(ctx, tenantID, accountID, meterID, idemKey)
	if err != nil || stateBeforeWAL.WALPersisted || !stateBeforeWAL.HasCommittedRes || stateBeforeWAL.Amount != 120 {
		t.Fatalf("LookupIdempotencyState before WAL mismatch: state=%+v err=%v", stateBeforeWAL, err)
	}

	err = repo.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		settled, sErr := repo.SettleCommittedReservationTx(ctx, tx, tenantID, accountID, idemKey)
		if sErr != nil || !settled {
			return fmt.Errorf("expected first settle=true, got settled=%v err=%w", settled, sErr)
		}
		settledAgain, sErr2 := repo.SettleCommittedReservationTx(ctx, tx, tenantID, accountID, idemKey)
		if sErr2 != nil || settledAgain {
			return fmt.Errorf("expected second settle=false, got settled=%v err=%w", settledAgain, sErr2)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("SettleCommittedReservationTx: %v", err)
	}

	evTime := time.Date(2026, 1, 1, 10, 20, 0, 0, time.UTC)
	if _, insErr := repo.InsertUsageEvent(ctx, nil, new(domain.UsageEvent{
		TenantID:       tenantID,
		EventID:        admRes.EventID,
		AccountID:      accountID,
		MeterID:        meterID,
		Amount:         120,
		IdempotencyKey: idemKey,
		EventTime:      evTime,
		ArrivalTime:    evTime.Add(time.Second),
		TargetWindowID: windowID,
		Status:         domain.UsageEventStatusAccepted,
	})); insErr != nil {
		t.Fatalf("InsertUsageEvent: %v", insErr)
	}

	stateAfterWAL, err := repo.LookupIdempotencyState(ctx, tenantID, accountID, meterID, idemKey)
	if err != nil || !stateAfterWAL.WALPersisted || stateAfterWAL.EventID != admRes.EventID || stateAfterWAL.RequestFingerprint == "" {
		t.Fatalf("LookupIdempotencyState after WAL mismatch: state=%+v err=%v", stateAfterWAL, err)
	}

	events, err := repo.ListUsageEventsByRange(ctx, tenantID, evTime.Add(-time.Minute), evTime.Add(time.Minute), "", 10)
	if err != nil || len(events) != 1 || events[0].EventID != admRes.EventID {
		t.Fatalf("ListUsageEventsByRange mismatch: events=%+v err=%v", events, err)
	}

	if _, closeErr := repo.CloseWindowSerializable(ctx, tenantID, windowID); closeErr != nil {
		t.Fatalf("CloseWindowSerializable: %v", closeErr)
	}
	seal, err := repo.GetWindowSeal(ctx, tenantID, windowID)
	if err != nil || seal.EventCount != 1 || seal.TotalMicrounits != 120 {
		t.Fatalf("GetWindowSeal mismatch: seal=%+v err=%v", seal, err)
	}

	refundKey := "idem-refund-01"
	refundCtx := postgres.WithIdempotencyKey(ctx, refundKey)
	if _, pErr := repo.PessimisticAdmit(refundCtx, tenantID, accountID, meterID, 50); pErr != nil {
		t.Fatalf("PessimisticAdmit for refund test: %v", pErr)
	}
	if rErr := repo.RefundQuota(refundCtx, tenantID, accountID, meterID, 50); rErr != nil {
		t.Fatalf("first RefundQuota: %v", rErr)
	}
	if rErr2 := repo.RefundQuota(refundCtx, tenantID, accountID, meterID, 50); rErr2 != nil {
		t.Fatalf("second RefundQuota: %v", rErr2)
	}
	afterRefundQB, _, err := repo.GetAccountBalance(ctx, tenantID, accountID, meterID)
	if err != nil || afterRefundQB.ConsumedAmount != 120 {
		t.Fatalf("expected ConsumedAmount=120 (no double refund), got qb=%+v err=%v", afterRefundQB, err)
	}

	if err := repo.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		_, uErr := tx.Exec(ctx, testUpdateAccountStatusSQL, tenantID, accountID, string(domain.AccountStatusSuspended))
		return uErr
	}); err != nil {
		t.Fatalf("suspend account: %v", err)
	}
	if _, err := repo.PessimisticAdmit(ctx, tenantID, accountID, meterID, 10); !errors.Is(err, postgres.ErrAccountInactive) {
		t.Fatalf("expected ErrAccountInactive on suspended account, got %v", err)
	}
	if _, err := repo.GetAccount(ctx, tenantID, accountID); !errors.Is(err, postgres.ErrAccountInactive) {
		t.Fatalf("expected ErrAccountInactive from GetAccount on suspended account, got %v", err)
	}
	if dErr, ok := errors.AsType[*domain.Error](postgres.ErrAccountInactive); !ok || dErr == nil || dErr.Code != domain.CodeAccountInactive {
		t.Fatalf("expected ErrAccountInactive to carry domain.CodeAccountInactive, got %+v", postgres.ErrAccountInactive)
	}
}

func TestIntegration_Wave2_RolesAndRLS_FSEC003_FSEC005(t *testing.T) {
	pool, repo := setupIsolatedPostgres(t)
	ctx := t.Context()
	tenantA, accountA, meterA, windowA := seedWindowFixture(ctx, t, repo, "rlsa")
	tenantB, _, _, _ := seedWindowFixture(ctx, t, repo, "rlsb")

	evTime := time.Date(2026, 1, 1, 10, 20, 0, 0, time.UTC)
	if _, err := repo.InsertUsageEvent(ctx, nil, new(domain.UsageEvent{
		TenantID:       tenantA,
		EventID:        "evt-rls-a",
		AccountID:      accountA,
		MeterID:        meterA,
		Amount:         10,
		IdempotencyKey: "idem-rls-a",
		EventTime:      evTime,
		ArrivalTime:    evTime,
		TargetWindowID: windowA,
		Status:         domain.UsageEventStatusAccepted,
	})); err != nil {
		t.Fatalf("InsertUsageEvent A: %v", err)
	}

	err := repo.WithTenantTx(ctx, tenantB, func(tx pgx.Tx) error {
		if _, roleErr := tx.Exec(ctx, formatIdentSQL(testSetLocalRoleSQL, "lateledger_reader")); roleErr != nil {
			return roleErr
		}
		var count int
		if qErr := tx.QueryRow(ctx, testCountUsageEventsByTenantSQL, tenantA).Scan(&count); qErr != nil {
			return qErr
		}
		if count != 0 {
			return fmt.Errorf("RLS violation: tenantB reader saw %d rows from tenantA", count)
		}
		spTx, spErr := tx.Begin(ctx)
		if spErr != nil {
			return spErr
		}
		_, insErr := spTx.Exec(ctx, testInsertForbiddenTenantSQL, uuid.New())
		if pgErr, ok := errors.AsType[*pgconn.PgError](insErr); !ok || pgErr == nil || pgErr.SQLState() != postgres.SQLStateInsufficientPrivilege {
			_ = spTx.Rollback(ctx)
			return fmt.Errorf("expected 42501 for reader INSERT, got %w", insErr)
		}
		return spTx.Rollback(ctx)
	})
	if err != nil {
		t.Fatalf("reader RLS/privilege check failed: %v", err)
	}

	for _, tc := range [...]struct {
		role, stmt string
	}{
		{role: "lateledger_ingest", stmt: testDeleteUsageEventsSQL},
		{role: "lateledger_consumer", stmt: testDeleteUsageEventsSQL},
		{role: "lateledger_consumer", stmt: testUpdateUsageEventsAmountSQL},
		{role: "lateledger_closer", stmt: testDeleteWindowSealsSQL},
	} {
		err = repo.WithTenantTx(ctx, tenantA, func(tx pgx.Tx) error {
			if _, rErr := tx.Exec(ctx, formatIdentSQL(testSetLocalRoleSQL, tc.role)); rErr != nil {
				return rErr
			}
			spTx, spErr := tx.Begin(ctx)
			if spErr != nil {
				return spErr
			}
			_, execErr := spTx.Exec(ctx, tc.stmt)
			if pgErr, ok := errors.AsType[*pgconn.PgError](execErr); !ok || pgErr == nil || pgErr.SQLState() != postgres.SQLStateInsufficientPrivilege {
				_ = spTx.Rollback(ctx)
				return fmt.Errorf("role %s stmt %q expected 42501, got %w", tc.role, tc.stmt, execErr)
			}
			return spTx.Rollback(ctx)
		})
		if err != nil {
			t.Fatalf("role privilege check failed: %v", err)
		}
	}

	overageMeter := "meter-overage-upsert"
	if err := repo.WithTenantTx(ctx, tenantA, func(tx pgx.Tx) error {
		if _, mErr := tx.Exec(ctx, testInsertMeterSQL, tenantA, overageMeter, "Overage", true, int64(-1000)); mErr != nil {
			return mErr
		}
		return repo.IncrementQuotaConsumed(ctx, tx, tenantA, accountA, overageMeter, 25)
	}); err != nil {
		t.Fatalf("IncrementQuotaConsumed upsert for missing balance row failed: %v", err)
	}
	_ = pool
}

func TestIntegration_Wave2_RepositoryContractCoverage_FTST003(t *testing.T) {
	pool, repo := setupIsolatedPostgres(t)
	traceID, tidErr := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	if tidErr != nil {
		t.Fatalf("parse trace ID: %v", tidErr)
	}
	spanID, sidErr := trace.SpanIDFromHex("00f067aa0ba902b7")
	if sidErr != nil {
		t.Fatalf("parse span ID: %v", sidErr)
	}
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	}))
	tenantID, accountA, meterID, windowID := seedWindowFixture(ctx, t, repo, "contract")
	accountB := "acc-contract-b"

	if err := repo.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, testInsertAccountSQL, tenantID, accountB, "Account B")
		return err
	}); err != nil {
		t.Fatalf("insert accountB: %v", err)
	}
	_ = pool

	acc, err := repo.GetAccount(ctx, tenantID, accountA)
	if err != nil || acc.Status != domain.AccountStatusActive {
		t.Fatalf("GetAccount: acc=%+v err=%v", acc, err)
	}
	if _, nErr := repo.GetAccount(ctx, tenantID, "missing-acc"); !errors.Is(nErr, postgres.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing account, got %v", nErr)
	}
	meter, err := repo.GetMeter(ctx, tenantID, meterID)
	if err != nil || meter.MeterID != meterID {
		t.Fatalf("GetMeter: meter=%+v err=%v", meter, err)
	}
	if _, nErr := repo.GetMeter(ctx, tenantID, "missing-meter"); !errors.Is(nErr, postgres.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing meter, got %v", nErr)
	}

	if _, _, topErr := repo.TopUpQuota(ctx, tenantID, accountA, meterID, 100); topErr != nil {
		t.Fatalf("TopUpQuota A: %v", topErr)
	}
	if _, _, overErr := repo.TopUpQuota(ctx, tenantID, accountA, meterID, math.MaxInt64); !errors.Is(overErr, domain.ErrAmountOverflow) {
		t.Fatalf("expected ErrAmountOverflow on TopUpQuota overflow, got %v", overErr)
	}
	if qb, qbErr := repo.GetQuotaBalance(ctx, tenantID, accountA, meterID); qbErr != nil || qb.AllocatedAmount != 100 {
		t.Fatalf("GetQuotaBalance: qb=%+v err=%v", qb, qbErr)
	}

	if badRes, pErr := repo.PessimisticAdmit(ctx, tenantID, accountA, meterID, 0); pErr != nil || badRes.Admitted {
		t.Fatalf("expected Admitted=false for 0 amount, got res=%+v err=%v", badRes, pErr)
	}
	if overRes, pErr := repo.PessimisticAdmit(ctx, tenantID, accountA, meterID, 500); pErr != nil || overRes.Admitted || overRes.Reason != domain.ReasonQuotaExceeded {
		t.Fatalf("expected QUOTA_EXCEEDED, got res=%+v err=%v", overRes, pErr)
	}

	orphanKey := "idem-orphan-01"
	orphanCtx := postgres.WithIdempotencyKey(ctx, orphanKey)
	if _, pErr := repo.PessimisticAdmit(orphanCtx, tenantID, accountA, meterID, 20); pErr != nil {
		t.Fatalf("PessimisticAdmit orphan: %v", pErr)
	}
	if replayRes, rErr := repo.LookupIdempotencyReplay(ctx, tenantID, accountA, meterID, orphanKey); rErr != nil || replayRes != nil {
		t.Fatalf("expected nil replay for orphaned reservation without WAL, got res=%+v err=%v", replayRes, rErr)
	}
	if replayAdmit, rErr := repo.PessimisticAdmit(orphanCtx, tenantID, accountA, meterID, 20); rErr != nil || !replayAdmit.Replay {
		t.Fatalf("expected replay=true in PessimisticAdmit on committed reservation, got res=%+v err=%v", replayAdmit, rErr)
	}

	evTime := time.Date(2026, 1, 1, 10, 30, 0, 0, time.UTC)
	if recErrA := repo.RecordUsageEvent(ctx, nil, new(domain.UsageEvent{
		TenantID:       tenantID,
		EventID:        "evt-contract-a",
		AccountID:      accountA,
		MeterID:        meterID,
		Amount:         20,
		IdempotencyKey: orphanKey,
		EventTime:      evTime,
		ArrivalTime:    evTime,
		TargetWindowID: windowID,
		Status:         domain.UsageEventStatusAccepted,
	})); recErrA != nil {
		t.Fatalf("RecordUsageEvent A: %v", recErrA)
	}
	if replayRes, rErr := repo.LookupIdempotencyReplay(ctx, tenantID, accountA, meterID, orphanKey); rErr != nil || replayRes == nil || !replayRes.Replay {
		t.Fatalf("expected durable replay after WAL insert, got res=%+v err=%v", replayRes, rErr)
	}
	if recErrB := repo.RecordUsageEvent(ctx, nil, new(domain.UsageEvent{
		TenantID:       tenantID,
		EventID:        "evt-contract-b",
		AccountID:      accountB,
		MeterID:        meterID,
		Amount:         35,
		IdempotencyKey: "idem-contract-b",
		EventTime:      evTime.Add(time.Minute),
		ArrivalTime:    evTime.Add(time.Minute),
		TargetWindowID: windowID,
		Status:         domain.UsageEventStatusAccepted,
	})); recErrB != nil {
		t.Fatalf("RecordUsageEvent B: %v", recErrB)
	}

	expired, err := repo.GetExpiredOpenWindows(postgres.WithTenantID(ctx, tenantID), evTime.Add(time.Hour))
	if err != nil || len(expired) != 1 || expired[0].WindowID != windowID {
		t.Fatalf("GetExpiredOpenWindows: wins=%+v err=%v", expired, err)
	}
	if tErr := repo.TransitionToClosing(ctx, tenantID, windowID); tErr != nil {
		t.Fatalf("TransitionToClosing: %v", tErr)
	}
	closing, err := repo.GetClosingWindows(ctx, evTime.Add(2*time.Hour))
	if err != nil || len(closing) != 1 || closing[0].WindowID != windowID {
		t.Fatalf("GetClosingWindows: wins=%+v err=%v", closing, err)
	}

	snaps, err := repo.CloseWindowSerializable(ctx, tenantID, windowID)
	if err != nil || len(snaps) != 2 {
		t.Fatalf("expected 2 snapshots from multi-account batch close, got snaps=%d err=%v", len(snaps), err)
	}
	if _, closeErr := repo.CloseWindowSerializable(ctx, tenantID, windowID); !errors.Is(closeErr, postgres.ErrAlreadyClosed) {
		t.Fatalf("expected ErrAlreadyClosed on second close, got %v", closeErr)
	}
	if _, missErr := repo.CloseWindowSerializable(ctx, tenantID, "missing-win"); !errors.Is(missErr, postgres.ErrNotFound) {
		t.Fatalf("expected ErrNotFound on missing close, got %v", missErr)
	}

	var effWin *domain.BillingWindow
	winClosed, _ := repo.GetBillingWindow(ctx, tenantID, windowID)
	if effErr := repo.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		var eErr error
		effWin, eErr = repo.EnsureEffectiveOpenWindowTx(ctx, tx, winClosed, evTime.Add(2*time.Hour))
		return eErr
	}); effErr != nil {
		t.Fatalf("EnsureEffectiveOpenWindowTx: %v", effErr)
	}

	if adjErr := repo.RecordLateAdjustment(ctx, nil, new(domain.LateAdjustment{
		AdjustmentID:      uuid.NewV7(),
		TenantID:          tenantID,
		SourceEventID:     "evt-contract-a",
		ClosedWindowID:    windowID,
		EffectiveWindowID: effWin.WindowID,
		AccountID:         accountA,
		MeterID:           meterID,
		Amount:            20,
		Reason:            domain.AdjustmentReasonLateArrival,
		CreatedAt:         evTime.Add(2 * time.Hour),
	})); adjErr != nil {
		t.Fatalf("RecordLateAdjustment: %v", adjErr)
	}

	inbox := new(domain.KafkaConsumerInbox{
		ConsumerGroup:       "cg-contract",
		Topic:               "topic-contract",
		Partition:           0,
		LastProcessedOffset: 42,
		FencingToken:        1,
	})
	if inbErr := repo.UpdateConsumerInbox(ctx, nil, inbox); inbErr != nil {
		t.Fatalf("UpdateConsumerInbox pool: %v", inbErr)
	}
	if inbTxErr := repo.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		inbox.LastProcessedOffset = 43
		return repo.UpdateConsumerInbox(ctx, tx, inbox)
	}); inbTxErr != nil {
		t.Fatalf("UpdateConsumerInbox tx: %v", inbTxErr)
	}

	if manualErr := repo.RecordLateAdjustment(ctx, nil, new(domain.LateAdjustment{
		AdjustmentID:      uuid.NewV7(),
		TenantID:          tenantID,
		SourceEventID:     "",
		ClosedWindowID:    "",
		EffectiveWindowID: effWin.WindowID,
		AccountID:         accountA,
		MeterID:           meterID,
		Amount:            -10,
		Reason:            domain.AdjustmentReasonDisputeRemission,
		Metadata:          `{"ticket":"T-123"}`,
		CreatedAt:         evTime.Add(2 * time.Hour),
	})); manualErr != nil {
		t.Fatalf("RecordLateAdjustment manual credit nullable FKs failed: %v", manualErr)
	}

	if incErr := repo.IncrementQuotaConsumed(ctx, nil, tenantID, accountA, meterID, 0); !errors.Is(incErr, domain.ErrNonPositiveAmount) {
		t.Fatalf("expected ErrNonPositiveAmount for 0 increment, got %v", incErr)
	}

	emptyExpired, err := repo.GetExpiredOpenWindows(ctx, evTime)
	if err != nil {
		t.Fatalf("GetExpiredOpenWindows empty check: %v", err)
	}
	if len(emptyExpired) != 0 {
		t.Fatalf("expected 0 expired windows at evTime, got %d", len(emptyExpired))
	}

	if suspErr := repo.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		_, uErr := tx.Exec(ctx, testUpdateTenantStatusSQL, tenantID, string(domain.TenantStatusSuspended))
		return uErr
	}); suspErr != nil {
		t.Fatalf("suspend tenant: %v", suspErr)
	}
	if _, accErr := repo.GetAccount(ctx, tenantID, accountA); !errors.Is(accErr, postgres.ErrAccountInactive) {
		t.Fatalf("expected ErrAccountInactive on suspended tenant GetAccount, got %v", accErr)
	}
	noActiveTenantsWins, noTenantsErr := repo.GetExpiredOpenWindows(ctx, evTime.Add(10*time.Hour))
	if noTenantsErr != nil || len(noActiveTenantsWins) != 0 {
		t.Fatalf("expected (nil, nil) with 0 active tenants (F-SEC-004), got wins=%d err=%v", len(noActiveTenantsWins), noTenantsErr)
	}
}

type sqlRecorderTracer struct {
	queries []string
	mu      sync.Mutex
}

func (s *sqlRecorderTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	s.mu.Lock()
	s.queries = append(s.queries, data.SQL)
	s.mu.Unlock()
	return ctx
}

func (*sqlRecorderTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (s *sqlRecorderTracer) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.queries))
	copy(out, s.queries)
	return out
}

func (s *sqlRecorderTracer) reset() {
	s.mu.Lock()
	s.queries = nil
	s.mu.Unlock()
}

func TestIntegration_TraceParentSQLAnnotation_FARC014(t *testing.T) {
	basePool, _ := setupIsolatedPostgres(t)
	tracer := new(sqlRecorderTracer)
	poolCfg := basePool.Config().Copy()
	poolCfg.ConnConfig.Tracer = tracer
	tracedPool, err := pgxpool.NewWithConfig(t.Context(), poolCfg)
	if err != nil {
		t.Fatalf("new traced pool: %v", err)
	}
	t.Cleanup(tracedPool.Close)
	repo := postgres.NewRepository(tracedPool)

	traceID, tidErr := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	if tidErr != nil {
		t.Fatalf("parse trace ID: %v", tidErr)
	}
	spanID, sidErr := trace.SpanIDFromHex("00f067aa0ba902b7")
	if sidErr != nil {
		t.Fatalf("parse span ID: %v", sidErr)
	}
	wantTP := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	wantPrefix := "/* traceparent='" + wantTP + "' */ "

	tracedCtx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	}))
	tenantID := uuid.New()
	if createErr := repo.CreateTenant(tracedCtx, new(domain.Tenant{
		TenantID:  tenantID,
		Name:      "Traced Tenant",
		Status:    domain.TenantStatusActive,
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
	})); createErr != nil {
		t.Fatalf("CreateTenant with trace context: %v", createErr)
	}

	annotatedCount := 0
	for _, q := range tracer.snapshot() {
		if strings.HasPrefix(q, wantPrefix) {
			annotatedCount++
		}
	}
	if annotatedCount == 0 {
		t.Fatalf("expected SQL sent to PostgreSQL to carry prefix %q, captured=%v", wantPrefix, tracer.snapshot())
	}

	tracer.reset()
	if _, listErr := repo.GetActiveTenants(t.Context()); listErr != nil {
		t.Fatalf("GetActiveTenants without trace context: %v", listErr)
	}
	for _, q := range tracer.snapshot() {
		if strings.Contains(q, "/* traceparent=") {
			t.Fatalf("expected traceparent SQL comment omitted when absent from ctx, got %q", q)
		}
	}

	tracer.reset()
	invalidCtx := trace.ContextWithSpanContext(t.Context(), trace.SpanContext{})
	if _, listErr := repo.GetActiveTenants(invalidCtx); listErr != nil {
		t.Fatalf("GetActiveTenants with invalid trace context: %v", listErr)
	}
	for _, q := range tracer.snapshot() {
		if strings.Contains(q, "/* traceparent=") {
			t.Fatalf("expected traceparent SQL comment omitted for invalid span context, got %q", q)
		}
	}
}

func TestIntegration_TenantWideIdempotencyAndEmptyMeterLookup(t *testing.T) {
	_, repo := setupIsolatedPostgres(t)
	ctx := t.Context()

	tenantID, accountA, meterA, windowID := seedWindowFixture(ctx, t, repo, "d09")
	accountB := "acc-d09-b"
	meterB := "meter-d09-b"

	if err := repo.WithTenantTx(ctx, tenantID, func(tx pgx.Tx) error {
		if _, aErr := tx.Exec(ctx, testInsertAccountSQL, tenantID, accountB, "Account B"); aErr != nil {
			return aErr
		}
		_, mErr := tx.Exec(ctx, testInsertMeterSQL, tenantID, meterB, "Meter B", false, int64(0))
		return mErr
	}); err != nil {
		t.Fatalf("seed second account/meter: %v", err)
	}

	if _, _, topErrA := repo.TopUpQuota(ctx, tenantID, accountA, meterA, 500); topErrA != nil {
		t.Fatalf("TopUpQuota A: %v", topErrA)
	}
	if _, _, topErrB := repo.TopUpQuota(ctx, tenantID, accountB, meterA, 500); topErrB != nil {
		t.Fatalf("TopUpQuota B: %v", topErrB)
	}
	if _, _, topErrAMeterB := repo.TopUpQuota(ctx, tenantID, accountA, meterB, 300); topErrAMeterB != nil {
		t.Fatalf("TopUpQuota A meterB: %v", topErrAMeterB)
	}

	qbEmpty, epochEmpty, err := repo.GetAccountBalance(ctx, tenantID, accountA, "")
	if err != nil {
		t.Fatalf("GetAccountBalance empty meterID: %v", err)
	}
	if qbEmpty.MeterID != meterA || epochEmpty < 1 {
		t.Fatalf("expected ordered meter %q with valid epoch, got meter=%q epoch=%d", meterA, qbEmpty.MeterID, epochEmpty)
	}
	qbDirect, err := repo.GetQuotaBalance(ctx, tenantID, accountA, "")
	if err != nil || qbDirect.MeterID != meterA {
		t.Fatalf("GetQuotaBalance empty meterID: qb=%+v err=%v", qbDirect, err)
	}

	resKey := "idem-tenant-wide-res"
	resCtx := postgres.WithIdempotencyKey(ctx, resKey)
	admRes, err := repo.PessimisticAdmit(resCtx, tenantID, accountA, meterA, 40)
	if err != nil || !admRes.Admitted {
		t.Fatalf("initial PessimisticAdmit A: res=%+v err=%v", admRes, err)
	}

	if _, conflictErr := repo.PessimisticAdmit(resCtx, tenantID, accountB, meterA, 40); conflictErr == nil {
		t.Fatal("expected conflict error reusing reservation idempotency key on accountB, got nil")
	} else if dErr, ok := errors.AsType[*domain.Error](conflictErr); !ok || dErr.Code != domain.CodeDuplicateEvent {
		t.Fatalf("expected CodeDuplicateEvent on cross-account reservation reuse, got %v", conflictErr)
	}

	if _, replayConflict := repo.LookupIdempotencyReplay(ctx, tenantID, accountB, meterA, resKey); replayConflict == nil {
		t.Fatal("expected CodeDuplicateEvent from LookupIdempotencyReplay for mismatched account on reservation")
	} else if dErr, ok := errors.AsType[*domain.Error](replayConflict); !ok || dErr.Code != domain.CodeDuplicateEvent {
		t.Fatalf("expected CodeDuplicateEvent from LookupIdempotencyReplay, got %v", replayConflict)
	}

	evTime := time.Date(2026, 1, 1, 10, 30, 0, 0, time.UTC)
	inserted, insErr := repo.InsertUsageEvent(ctx, nil, new(domain.UsageEvent{
		TenantID:       tenantID,
		EventID:        admRes.EventID,
		AccountID:      accountA,
		MeterID:        meterA,
		Amount:         40,
		IdempotencyKey: resKey,
		EventTime:      evTime,
		ArrivalTime:    evTime,
		TargetWindowID: windowID,
		Status:         domain.UsageEventStatusAccepted,
	}))
	if insErr != nil || !inserted {
		t.Fatalf("InsertUsageEvent A: inserted=%v err=%v", inserted, insErr)
	}

	dupInserted, dupErr := repo.InsertUsageEvent(ctx, nil, new(domain.UsageEvent{
		TenantID:       tenantID,
		EventID:        "evt-cross-account-dup",
		AccountID:      accountB,
		MeterID:        meterA,
		Amount:         40,
		IdempotencyKey: resKey,
		EventTime:      evTime,
		ArrivalTime:    evTime,
		TargetWindowID: windowID,
		Status:         domain.UsageEventStatusAccepted,
	}))
	if dupErr != nil || dupInserted {
		t.Fatalf("expected cross-account InsertUsageEvent to safely no-op via uq_usage_events_tenant_idem, got inserted=%v err=%v", dupInserted, dupErr)
	}

	if _, walConflict := repo.PessimisticAdmit(resCtx, tenantID, accountB, meterA, 40); walConflict == nil {
		t.Fatal("expected conflict error reusing persisted idempotency key on accountB, got nil")
	} else if dErr, ok := errors.AsType[*domain.Error](walConflict); !ok || dErr.Code != domain.CodeDuplicateEvent {
		t.Fatalf("expected CodeDuplicateEvent on cross-account persisted reuse, got %v", walConflict)
	}

	if _, meterConflict := repo.LookupIdempotencyReplay(ctx, tenantID, accountA, meterB, resKey); meterConflict == nil {
		t.Fatal("expected CodeDuplicateEvent from LookupIdempotencyReplay for mismatched meterID")
	} else if dErr, ok := errors.AsType[*domain.Error](meterConflict); !ok || dErr.Code != domain.CodeDuplicateEvent {
		t.Fatalf("expected CodeDuplicateEvent for mismatched meterID, got %v", meterConflict)
	}

	st, stErr := repo.LookupIdempotencyState(ctx, tenantID, accountB, meterA, resKey)
	if stErr != nil || st.AccountID != accountA || st.RequestFingerprint != domain.RequestFingerprint(accountA, meterA, 40) {
		t.Fatalf("expected LookupIdempotencyState to surface stored owner %q and canonical fingerprint, got st=%+v err=%v", accountA, st, stErr)
	}

	traceID, tidErr := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	if tidErr != nil {
		t.Fatalf("parse trace ID: %v", tidErr)
	}
	spanID, sidErr := trace.SpanIDFromHex("00f067aa0ba902b7")
	if sidErr != nil {
		t.Fatalf("parse span ID: %v", sidErr)
	}
	tracedCtx := trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	}))
	tracer := new(sqlRecorderTracer)
	poolCfg := repo.Pool().Config().Copy()
	poolCfg.ConnConfig.Tracer = tracer
	tracedPool, poolErr := pgxpool.NewWithConfig(ctx, poolCfg)
	if poolErr != nil {
		t.Fatalf("new traced pool: %v", poolErr)
	}
	defer tracedPool.Close()
	tracedRepo := postgres.NewRepository(tracedPool)

	if _, closeErr := tracedRepo.CloseWindowSerializable(tracedCtx, tenantID, windowID); closeErr != nil {
		t.Fatalf("CloseWindowSerializable traced: %v", closeErr)
	}
	wantPrefix := "/* traceparent='00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01' */ "
	wantSnapshotSQL := strings.TrimSpace(testInsertWindowSnapshotSQL)
	foundSnapshotInsert := false
	for _, q := range tracer.snapshot() {
		if strings.HasPrefix(q, wantPrefix) && strings.Contains(q, wantSnapshotSQL) {
			foundSnapshotInsert = true
			break
		}
	}
	if !foundSnapshotInsert {
		t.Fatalf("expected execSnapshotBatch to carry traceparent SQL prefix %q, captured=%v", wantPrefix, tracer.snapshot())
	}
}
