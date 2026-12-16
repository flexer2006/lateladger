INSERT INTO quota_balances (tenant_id, account_id, meter_id, allocated_amount, consumed_amount, version, updated_at)
VALUES ($1, $2, $3, 0, $4, 1, NOW())
ON CONFLICT (tenant_id, account_id, meter_id)
DO UPDATE SET
    consumed_amount = quota_balances.consumed_amount + EXCLUDED.consumed_amount,
    version = quota_balances.version + 1,
    updated_at = NOW()
