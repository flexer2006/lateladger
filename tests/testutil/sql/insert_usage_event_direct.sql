INSERT INTO usage_events (tenant_id, event_id, account_id, meter_id, amount, idempotency_key, event_time, target_window_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8);
