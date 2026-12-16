SELECT meter_id, event_count, total_microunits, seal_sha256
FROM window_seals
WHERE tenant_id = $1
  AND window_id = $2
