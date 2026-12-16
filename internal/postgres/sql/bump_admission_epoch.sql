UPDATE accounts
SET admission_epoch = admission_epoch + 1, updated_at = NOW()
WHERE tenant_id = $1 AND account_id = $2
RETURNING admission_epoch