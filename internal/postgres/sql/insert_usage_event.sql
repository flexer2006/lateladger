INSERT INTO usage_events (
	tenant_id, event_id, account_id, meter_id, amount,
	idempotency_key, event_time, arrival_time, target_window_id, trace_context, status, metadata
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NULLIF($9, ''), $10, COALESCE(NULLIF($11, ''), 'ACCEPTED'), $12)
ON CONFLICT DO NOTHING
RETURNING event_id
