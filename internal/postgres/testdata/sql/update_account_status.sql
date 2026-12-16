UPDATE accounts
SET status = $3
WHERE tenant_id = $1
  AND account_id = $2
