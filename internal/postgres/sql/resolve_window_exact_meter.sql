SELECT tenant_id, window_id, meter_id, start_time, end_time,
       watermark_time, grace_period_seconds, status, created_at, closed_at
FROM billing_windows
WHERE tenant_id = $1
  AND meter_id = $2
  AND start_time <= $3
  AND $3 < end_time
ORDER BY
  CASE status
    WHEN 'OPEN' THEN 0
    WHEN 'PENDING_CLOSE' THEN 1
    WHEN 'CLOSED' THEN 2
    WHEN 'ARCHIVED' THEN 3
    ELSE 4
  END ASC,
  start_time DESC
LIMIT 1
FOR SHARE
