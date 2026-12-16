SELECT COUNT(*)
FROM late_adjustments
WHERE tenant_id = $1 AND closed_window_id = $2;
