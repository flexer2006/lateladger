INSERT INTO quota_balances (tenant_id, account_id, meter_id, allocated_amount, consumed_amount, version)
VALUES ($1, $2, $3, $4, 0, 1)
ON CONFLICT (tenant_id, account_id, meter_id) DO UPDATE
SET allocated_amount = EXCLUDED.allocated_amount, consumed_amount = 0;
