INSERT INTO late_adjustments (
	adjustment_id, tenant_id, source_event_id, closed_window_id,
	effective_window_id, account_id, meter_id, amount, reason, metadata, created_at
) VALUES ($1, $2, NULLIF($3, ''), NULLIF($4, ''), $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT (tenant_id, source_event_id, reason) DO NOTHING
