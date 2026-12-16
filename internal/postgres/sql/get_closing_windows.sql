SELECT tenant_id, window_id, meter_id, start_time, end_time,
       watermark_time, grace_period_seconds, status, created_at, closed_at
FROM billing_windows
WHERE status = 'PENDING_CLOSE' AND watermark_time <= $1
ORDER BY watermark_time ASC