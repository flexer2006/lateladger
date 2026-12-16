SELECT COALESCE(SUM(total_amount), 0)
FROM window_snapshots
WHERE tenant_id = $1
  AND window_id = $2
