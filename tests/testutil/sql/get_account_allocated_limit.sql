SELECT allocated_amount
FROM quota_balances
WHERE tenant_id = $1 AND account_id = $2
LIMIT 1;
