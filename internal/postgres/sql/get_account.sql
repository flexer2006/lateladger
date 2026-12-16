SELECT a.tenant_id, a.account_id, a.name, a.status, a.currency, a.metadata, a.admission_epoch, a.created_at, a.updated_at, t.status
FROM accounts a
JOIN tenants t ON t.tenant_id = a.tenant_id
WHERE a.tenant_id = $1 AND a.account_id = $2
