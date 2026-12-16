SELECT 1
FROM usage_events
WHERE tenant_id = $1 AND account_id = $2 AND idempotency_key = $3
LIMIT 1;
