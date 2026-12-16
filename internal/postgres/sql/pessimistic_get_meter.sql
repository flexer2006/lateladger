SELECT allow_overage, overage_limit
FROM meters
WHERE tenant_id = $1 AND meter_id = $2