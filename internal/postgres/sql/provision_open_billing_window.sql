INSERT INTO billing_windows (
	tenant_id, window_id, meter_id, start_time, end_time,
	watermark_time, grace_period_seconds, status, created_at, updated_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, 'OPEN', NOW(), NOW())
ON CONFLICT (tenant_id, window_id) DO NOTHING