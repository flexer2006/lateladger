package testutil

import (
	"context"
	_ "embed"
	"fmt"
	"strings"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/flexer2006/lateledger/internal/postgres"
)

const (
	TableUsageEvents     = "usage_events"
	TableBillingWindows  = "billing_windows"
	TableWindowSnapshots = "window_snapshots"
	TableLateAdjustments = "late_adjustments"
)

var (
	//go:embed sql/truncate_tables.sql
	truncateTablesSQL string

	//go:embed sql/upsert_tenant.sql
	upsertTenantSQL string

	//go:embed sql/upsert_meter.sql
	upsertMeterSQL string

	//go:embed sql/ensure_meter.sql
	ensureMeterSQL string

	//go:embed sql/upsert_account.sql
	upsertAccountSQL string

	//go:embed sql/quota_balance_exists.sql
	quotaBalanceExistsSQL string

	//go:embed sql/get_account_allocated_limit.sql
	getAccountAllocatedLimitSQL string

	//go:embed sql/ensure_quota_balance.sql
	ensureQuotaBalanceSQL string

	//go:embed sql/upsert_quota_balance.sql
	upsertQuotaBalanceSQL string

	//go:embed sql/get_account_summary.sql
	getAccountSummarySQL string

	//go:embed sql/rollback_quota_balance.sql
	rollbackQuotaBalanceSQL string

	//go:embed sql/rollback_reservations.sql
	rollbackReservationsSQL string

	//go:embed sql/ensure_billing_window.sql
	ensureBillingWindowSQL string

	//go:embed sql/insert_usage_event.sql
	insertUsageEventSQL string

	//go:embed sql/insert_usage_event_direct.sql
	InsertUsageEventDirectSQL string

	//go:embed sql/increment_quota_consumed.sql
	incrementQuotaConsumedSQL string

	//go:embed sql/upsert_inbox_offset.sql
	upsertInboxOffsetSQL string

	//go:embed sql/get_inbox_offset.sql
	getInboxOffsetSQL string

	//go:embed sql/get_inbox_offset_by_group.sql
	getInboxOffsetByGroupSQL string

	//go:embed sql/has_usage_event_by_account_key.sql
	hasUsageEventByAccountKeySQL string

	//go:embed sql/list_usage_events_for_account.sql
	listUsageEventsForAccountSQL string

	//go:embed sql/sum_usage_events.sql
	sumUsageEventsSQL string

	//go:embed sql/update_window_snapshot_amount.sql
	updateWindowSnapshotAmountSQL string

	//go:embed sql/delete_window_snapshot.sql
	deleteWindowSnapshotSQL string

	//go:embed sql/set_billing_window_status.sql
	setBillingWindowStatusSQL string

	//go:embed sql/count_usage_events_by_tenant.sql
	countUsageEventsByTenantSQL string

	//go:embed sql/count_late_adjustments_by_tenant.sql
	countLateAdjustmentsByTenantSQL string

	//go:embed sql/count_late_adjustments_by_closed_window.sql
	countLateAdjustmentsByClosedWindowSQL string

	//go:embed sql/list_late_adjustments_by_closed_window.sql
	listLateAdjustmentsByClosedWindowSQL string

	//go:embed sql/get_window_snapshot_summary.sql
	getWindowSnapshotSummarySQL string

	//go:embed sql/get_usage_event_target_window.sql
	getUsageEventTargetWindowSQL string

	//go:embed sql/get_late_adjustment_details.sql
	getLateAdjustmentDetailsSQL string

	//go:embed sql/mutate_usage_events_update_by_window.sql
	MutateUsageEventsUpdateByWindowSQL string

	//go:embed sql/mutate_usage_events_delete_by_window.sql
	MutateUsageEventsDeleteByWindowSQL string

	//go:embed sql/mutate_late_adjustments_update_by_window.sql
	MutateLateAdjustmentsUpdateByWindowSQL string

	//go:embed sql/mutate_late_adjustments_delete_by_window.sql
	MutateLateAdjustmentsDeleteByWindowSQL string

	//go:embed sql/ensure_app_role_grants.sql
	EnsureAppRoleGrantsSQL string

	//go:embed sql/set_app_role.sql
	SetAppRoleSQL string

	//go:embed sql/reset_role.sql
	ResetRoleSQL string

	//go:embed sql/set_tenant_config.sql
	SetTenantConfigSQL string

	//go:embed sql/count_usage_events_all.sql
	CountUsageEventsAllSQL string

	//go:embed sql/update_usage_events_zero_by_tenant.sql
	UpdateUsageEventsZeroByTenantSQL string

	//go:embed sql/count_active_tenants.sql
	CountActiveTenantsSQL string

	//go:embed sql/select_active_tenants_fn.sql
	SelectActiveTenantsFnSQL string

	//go:embed sql/delete_all_usage_events.sql
	deleteAllUsageEventsSQL string

	//go:embed sql/delete_all_billing_windows.sql
	deleteAllBillingWindowsSQL string

	//go:embed sql/delete_all_window_snapshots.sql
	deleteAllWindowSnapshotsSQL string

	//go:embed sql/delete_all_late_adjustments.sql
	deleteAllLateAdjustmentsSQL string

	//go:embed sql/truncate_usage_events.sql
	truncateUsageEventsSQL string

	//go:embed sql/truncate_billing_windows.sql
	truncateBillingWindowsSQL string

	//go:embed sql/truncate_window_snapshots.sql
	truncateWindowSnapshotsSQL string

	//go:embed sql/truncate_late_adjustments.sql
	truncateLateAdjustmentsSQL string

	MutateWindowSnapshotsUpdateSQL = updateWindowSnapshotAmountSQL
	MutateWindowSnapshotsDeleteSQL = deleteWindowSnapshotSQL
	MutateBillingWindowsReopenSQL  = setBillingWindowStatusSQL

	DeleteTableQueries = map[string]string{
		TableUsageEvents:     deleteAllUsageEventsSQL,
		TableBillingWindows:  deleteAllBillingWindowsSQL,
		TableWindowSnapshots: deleteAllWindowSnapshotsSQL,
		TableLateAdjustments: deleteAllLateAdjustmentsSQL,
	}
	TruncateTableQueries = map[string]string{
		TableUsageEvents:     truncateUsageEventsSQL,
		TableBillingWindows:  truncateBillingWindowsSQL,
		TableWindowSnapshots: truncateWindowSnapshotsSQL,
		TableLateAdjustments: truncateLateAdjustmentsSQL,
	}
)

type WindowSnapshotSummary struct {
	PayloadChecksum string
	TotalAmount     int64
}

type LateAdjustmentDetail struct {
	SourceEventID, ClosedWindowID, EffectiveWindowID, Reason string
	Amount                                                   int64
}

func CountUsageEventsByTenant(ctx context.Context, repo *postgres.Repo, tenantUUID uuid.UUID) (int, error) {
	var count int
	err := repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, countUsageEventsByTenantSQL, tenantUUID).Scan(&count)
	})
	return count, err
}

func CountLateAdjustmentsByTenant(ctx context.Context, repo *postgres.Repo, tenantUUID uuid.UUID) (int, error) {
	var count int
	err := repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, countLateAdjustmentsByTenantSQL, tenantUUID).Scan(&count)
	})
	return count, err
}

func CountLateAdjustmentsByClosedWindow(ctx context.Context, repo *postgres.Repo, tenantUUID uuid.UUID, closedWindowID string) (int, error) {
	var count int
	err := repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, countLateAdjustmentsByClosedWindowSQL, tenantUUID, closedWindowID).Scan(&count)
	})
	return count, err
}

func ListLateAdjustmentsByClosedWindow(ctx context.Context, repo *postgres.Repo, tenantUUID uuid.UUID, closedWindowID string) ([]LateAdjustmentDetail, error) {
	var details []LateAdjustmentDetail
	err := repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		rows, qErr := tx.Query(ctx, listLateAdjustmentsByClosedWindowSQL, tenantUUID, closedWindowID)
		if qErr != nil {
			return qErr
		}
		var collectErr error
		details, collectErr = pgx.CollectRows(rows, func(row pgx.CollectableRow) (LateAdjustmentDetail, error) {
			var d LateAdjustmentDetail
			scanErr := row.Scan(
				&d.SourceEventID,
				&d.ClosedWindowID,
				&d.EffectiveWindowID,
				&d.Amount,
				&d.Reason,
			)
			return d, scanErr
		})
		return collectErr
	})
	return details, err
}

func GetWindowSnapshotSummary(ctx context.Context, repo *postgres.Repo, tenantUUID uuid.UUID, windowID string) (WindowSnapshotSummary, error) {
	var summary WindowSnapshotSummary
	err := repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, getWindowSnapshotSummarySQL, tenantUUID, windowID).Scan(&summary.TotalAmount, &summary.PayloadChecksum)
	})
	return summary, err
}

func GetUsageEventTargetWindow(ctx context.Context, repo *postgres.Repo, tenantUUID uuid.UUID, eventID string) (*string, error) {
	var targetWindow *string
	err := repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, getUsageEventTargetWindowSQL, tenantUUID, eventID).Scan(&targetWindow)
	})
	return targetWindow, err
}

func GetLateAdjustmentDetails(ctx context.Context, repo *postgres.Repo, tenantUUID uuid.UUID) (LateAdjustmentDetail, error) {
	var detail LateAdjustmentDetail
	err := repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, getLateAdjustmentDetailsSQL, tenantUUID).Scan(
			&detail.SourceEventID,
			&detail.ClosedWindowID,
			&detail.EffectiveWindowID,
			&detail.Amount,
			&detail.Reason,
		)
	})
	return detail, err
}

func GetInboxOffsetByGroup(ctx context.Context, pool *pgxpool.Pool, consumerGroup, topic string, partition int32) (int64, error) {
	var offset int64
	err := pool.QueryRow(ctx, getInboxOffsetByGroupSQL, consumerGroup, topic, partition).Scan(&offset)
	return offset, err
}

func AssertClosedWindowMutationRejected(ctx context.Context, repo *postgres.Repo, tenantUUID uuid.UUID, query, wantErrSubstr string, args ...any) error {
	err := repo.WithTenantTx(ctx, tenantUUID, func(tx pgx.Tx) error {
		_, execErr := tx.Exec(ctx, query, args...)
		return execErr
	})
	if err == nil {
		return fmt.Errorf("expected error containing %q, got nil", wantErrSubstr)
	}
	if !strings.Contains(err.Error(), wantErrSubstr) {
		return fmt.Errorf("expected error containing %q, got: %w", wantErrSubstr, err)
	}

	return nil
}

func AssertTablePrivilegeDenied(ctx context.Context, pool *pgxpool.Pool, query string) error {
	if _, err := pool.Exec(ctx, query); err == nil {
		return fmt.Errorf("expected privilege denial for query %q, but succeeded", query)
	}

	return nil
}
