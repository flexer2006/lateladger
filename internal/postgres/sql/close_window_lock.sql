SELECT tenant_id, window_id, meter_id, start_time, end_time, watermark_time, grace_period_seconds, status
FROM billing_windows
WHERE tenant_id = $1 AND window_id = $2
FOR UPDATE