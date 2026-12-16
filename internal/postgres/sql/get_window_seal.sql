SELECT tenant_id, window_id, meter_id, event_count, total_microunits, seal_sha256, sealed_by, closed_at
FROM window_seals
WHERE tenant_id = $1 AND window_id = $2
