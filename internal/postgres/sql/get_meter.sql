SELECT tenant_id, meter_id, name, unit, reset_frequency, allow_overage, overage_limit, created_at
FROM meters
WHERE tenant_id = $1 AND meter_id = $2