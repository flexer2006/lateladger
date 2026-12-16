INSERT INTO window_snapshots (
	snapshot_id, tenant_id, window_id, account_id, meter_id,
	total_amount, event_count, payload_checksum, closed_at, closed_by, created_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)