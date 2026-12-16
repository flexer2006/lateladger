SELECT COUNT(*)
FROM usage_events
WHERE tenant_id = $1;
