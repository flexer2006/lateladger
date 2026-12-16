SELECT event_id, account_id, meter_id, amount
FROM usage_events
WHERE tenant_id = $1 AND idempotency_key = $2
LIMIT 1
