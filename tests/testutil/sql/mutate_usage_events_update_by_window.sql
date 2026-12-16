UPDATE usage_events
SET amount = amount + 1000
WHERE tenant_id = $1 AND target_window_id = $2;
