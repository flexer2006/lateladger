SELECT tenant_id, window_id, meter_id, start_time, end_time,
       watermark_time, grace_period_seconds, status, created_at, closed_at
FROM billing_windows
WHERE tenant_id = $1
  AND window_id <> $2
  AND meter_id = $3
  AND status IN ('OPEN', 'PENDING_CLOSE')
  AND (start_time >= $4 OR (start_time <= $5 AND $5 < end_time))
ORDER BY
  CASE status WHEN 'OPEN' THEN 0 ELSE 1 END ASC,
  start_time ASC
LIMIT 1