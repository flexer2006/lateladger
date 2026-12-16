SELECT COUNT(*)
FROM late_adjustments
WHERE tenant_id = $1;
