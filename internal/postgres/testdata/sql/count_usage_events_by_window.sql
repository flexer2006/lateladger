SELECT COUNT(*)
FROM usage_events
WHERE tenant_id = $1
  AND target_window_id = $2
