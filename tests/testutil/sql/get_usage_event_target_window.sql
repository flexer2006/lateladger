SELECT target_window_id
FROM usage_events
WHERE tenant_id = $1 AND event_id = $2;
