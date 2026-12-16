INSERT INTO quota_balances (tenant_id, account_id, meter_id, allocated_amount, consumed_amount, version, updated_at)
VALUES ($1, $2, $3, $4, 0, 1, NOW())
ON CONFLICT (tenant_id, account_id, meter_id)
DO UPDATE SET
    allocated_amount = quota_balances.allocated_amount + EXCLUDED.allocated_amount,
    version = quota_balances.version + 1,
    updated_at = NOW()
RETURNING tenant_id, account_id, meter_id, allocated_amount, consumed_amount, remaining_amount, version, updated_at
