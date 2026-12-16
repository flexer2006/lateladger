SELECT tenant_id, window_id, meter_id, start_time, end_time,
       watermark_time, grace_period_seconds, status, created_at, closed_at
FROM billing_windows
WHERE status = 'OPEN' AND end_time <= $1
ORDER BY end_time ASC