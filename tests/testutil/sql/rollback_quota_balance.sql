UPDATE quota_balances
SET consumed_amount = GREATEST(0, consumed_amount - $3)
WHERE tenant_id = $1 AND account_id = $2;
