SELECT coalesce(sum(amount), 0)
FROM usage_events
WHERE tenant_id = $1 AND account_id = $2;
