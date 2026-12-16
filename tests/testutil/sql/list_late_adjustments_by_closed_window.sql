SELECT source_event_id, closed_window_id, effective_window_id, amount, reason
FROM late_adjustments
WHERE tenant_id = $1 AND closed_window_id = $2
ORDER BY created_at ASC, source_event_id ASC;
