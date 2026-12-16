INSERT INTO meters (tenant_id, meter_id, name, unit, reset_frequency, allow_overage, overage_limit)
VALUES ($1, $2, $3, 'MICRO_UNITS', 'MONTHLY', $4, 0)
ON CONFLICT (tenant_id, meter_id) DO UPDATE SET allow_overage = EXCLUDED.allow_overage;
