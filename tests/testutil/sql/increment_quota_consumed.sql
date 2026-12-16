UPDATE quota_balances
SET consumed_amount = consumed_amount + $3
WHERE tenant_id = $1 AND account_id = $2 AND meter_id = $4;
