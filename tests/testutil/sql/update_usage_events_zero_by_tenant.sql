UPDATE usage_events
SET amount = 0
WHERE tenant_id = $1;
