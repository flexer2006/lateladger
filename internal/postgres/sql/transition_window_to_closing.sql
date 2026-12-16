UPDATE billing_windows
SET status = 'PENDING_CLOSE', updated_at = NOW()
WHERE tenant_id = $1 AND window_id = $2 AND status = 'OPEN'