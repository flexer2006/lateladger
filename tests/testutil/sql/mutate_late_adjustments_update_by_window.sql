UPDATE late_adjustments
SET amount = 999999
WHERE tenant_id = $1 AND closed_window_id = $2;
