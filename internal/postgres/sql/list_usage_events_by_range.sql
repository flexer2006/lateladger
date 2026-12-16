SELECT tenant_id, event_id, account_id, meter_id, amount,
       idempotency_key, event_time, arrival_time, COALESCE(target_window_id, ''), COALESCE(trace_context, ''), status, metadata
FROM usage_events
WHERE tenant_id = $1
  AND event_time >= $2
  AND event_time < $3
  AND ($4 = '' OR event_id > $4)
ORDER BY event_id ASC
LIMIT $5
