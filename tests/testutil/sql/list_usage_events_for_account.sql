SELECT e.event_id,
       coalesce(t.name, e.tenant_id::text),
       e.account_id,
       e.meter_id,
       coalesce(e.target_window_id, ''),
       e.amount,
       e.idempotency_key,
       e.event_time,
       coalesce(e.trace_context, ''),
       e.arrival_time
FROM usage_events e
LEFT JOIN tenants t ON e.tenant_id = t.tenant_id
WHERE e.tenant_id = $1 AND e.account_id = $2
ORDER BY e.event_time ASC;
