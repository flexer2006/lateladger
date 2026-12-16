package postgres

import _ "embed"

var (
	//go:embed sql/create_schema_migrations.sql
	createSchemaMigrationsSQL string

	//go:embed sql/select_migration_checksum.sql
	selectMigrationChecksumSQL string

	//go:embed sql/insert_schema_migration.sql
	insertSchemaMigrationSQL string

	//go:embed sql/check_tenants_table.sql
	checkTenantsTableSQL string

	//go:embed sql/bind_session_context.sql
	bindSessionContextSQL string

	//go:embed sql/create_tenant.sql
	createTenantSQL string

	//go:embed sql/get_active_tenants.sql
	getActiveTenantsSQL string

	//go:embed sql/get_active_tenants_fallback.sql
	getActiveTenantsFallbackSQL string

	//go:embed sql/get_account.sql
	getAccountSQL string

	//go:embed sql/bump_admission_epoch.sql
	bumpAdmissionEpochSQL string

	//go:embed sql/get_meter.sql
	getMeterSQL string

	//go:embed sql/get_quota_balance.sql
	getQuotaBalanceSQL string

	//go:embed sql/increment_quota_consumed.sql
	incrementQuotaConsumedSQL string

	//go:embed sql/top_up_quota_balance.sql
	topUpQuotaBalanceSQL string

	//go:embed sql/pessimistic_lock_account.sql
	pessimisticLockAccountSQL string

	//go:embed sql/pessimistic_get_meter.sql
	pessimisticGetMeterSQL string

	//go:embed sql/pessimistic_lock_balance.sql
	pessimisticLockBalanceSQL string

	//go:embed sql/pessimistic_init_balance.sql
	pessimisticInitBalanceSQL string

	//go:embed sql/pessimistic_check_usage_event.sql
	pessimisticCheckUsageEventSQL string

	//go:embed sql/pessimistic_lock_reservation.sql
	pessimisticLockReservationSQL string

	//go:embed sql/pessimistic_upsert_reservation.sql
	pessimisticUpsertReservationSQL string

	//go:embed sql/settle_committed_reservation.sql
	settleCommittedReservationSQL string

	//go:embed sql/enqueue_invalidation_outbox.sql
	enqueueInvalidationOutboxSQL string

	//go:embed sql/claim_pending_invalidations.sql
	claimPendingInvalidationsSQL string

	//go:embed sql/mark_invalidation_processed.sql
	markInvalidationProcessedSQL string

	//go:embed sql/record_invalidation_failure.sql
	recordInvalidationFailureSQL string

	//go:embed sql/lookup_idempotency_usage_event.sql
	lookupIdempotencyUsageEventSQL string

	//go:embed sql/lookup_idempotency_reservation.sql
	lookupIdempotencyReservationSQL string

	//go:embed sql/lookup_idempotency_state.sql
	lookupIdempotencyStateSQL string

	//go:embed sql/refund_release_reservation.sql
	refundReleaseReservationSQL string

	//go:embed sql/refund_quota_balance.sql
	refundQuotaBalanceSQL string

	//go:embed sql/insert_usage_event.sql
	insertUsageEventSQL string

	//go:embed sql/list_usage_events_by_range.sql
	listUsageEventsByRangeSQL string

	//go:embed sql/create_billing_window.sql
	createBillingWindowSQL string

	//go:embed sql/get_billing_window.sql
	getBillingWindowSQL string

	//go:embed sql/get_billing_window_for_share.sql
	getBillingWindowForShareSQL string

	//go:embed sql/get_active_window.sql
	getActiveWindowSQL string

	//go:embed sql/resolve_window_exact_meter.sql
	resolveWindowExactMeterSQL string

	//go:embed sql/find_effective_open_window.sql
	findEffectiveOpenWindowSQL string

	//go:embed sql/provision_open_billing_window.sql
	provisionOpenBillingWindowSQL string

	//go:embed sql/close_window_lock.sql
	closeWindowLockSQL string

	//go:embed sql/close_window_select_events.sql
	closeWindowSelectEventsSQL string

	//go:embed sql/insert_window_snapshot.sql
	insertWindowSnapshotSQL string

	//go:embed sql/insert_window_seal.sql
	insertWindowSealSQL string

	//go:embed sql/get_window_seal.sql
	getWindowSealSQL string

	//go:embed sql/close_window_mark_closed.sql
	closeWindowMarkClosedSQL string

	//go:embed sql/get_expired_open_windows.sql
	getExpiredOpenWindowsSQL string

	//go:embed sql/transition_window_to_closing.sql
	transitionWindowToClosingSQL string

	//go:embed sql/get_closing_windows.sql
	getClosingWindowsSQL string

	//go:embed sql/insert_late_adjustment.sql
	insertLateAdjustmentSQL string

	//go:embed sql/upsert_consumer_inbox.sql
	upsertConsumerInboxSQL string
)
