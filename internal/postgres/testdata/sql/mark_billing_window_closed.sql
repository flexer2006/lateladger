UPDATE billing_windows
SET status = 'CLOSED', closed_at = NOW(), final_units = 0
WHERE tenant_id = $1
  AND window_id = $2
