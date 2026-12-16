UPDATE window_snapshots
SET total_amount = $1
WHERE tenant_id = $2 AND window_id = $3;
