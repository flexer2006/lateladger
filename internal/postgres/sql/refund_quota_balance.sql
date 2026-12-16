UPDATE quota_balances
SET consumed_amount = GREATEST(0, consumed_amount - $4),
    version = version + 1,
    updated_at = NOW()
WHERE tenant_id = $1 AND account_id = $2 AND meter_id = $3