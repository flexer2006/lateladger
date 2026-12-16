SELECT a.admission_epoch, a.status, t.status
FROM accounts a
JOIN tenants t ON t.tenant_id = a.tenant_id
WHERE a.tenant_id = $1 AND a.account_id = $2
FOR UPDATE OF a
