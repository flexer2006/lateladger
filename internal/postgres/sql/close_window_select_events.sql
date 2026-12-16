SELECT event_id, account_id, amount, event_time
FROM usage_events
WHERE tenant_id = $1 AND target_window_id = $2
ORDER BY account_id ASC, event_time ASC, event_id ASC