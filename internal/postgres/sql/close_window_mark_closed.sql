UPDATE billing_windows
SET status = 'CLOSED', closed_at = $3, final_units = $4, updated_at = NOW()
WHERE tenant_id = $1 AND window_id = $2
