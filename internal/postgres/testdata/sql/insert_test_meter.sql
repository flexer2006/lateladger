INSERT INTO meters (tenant_id, meter_id, name, unit, reset_frequency, allow_overage, overage_limit)
VALUES ($1, $2, $3, 'tokens', 'HOURLY', $4, $5)
