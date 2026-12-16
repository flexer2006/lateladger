INSERT INTO accounts (tenant_id, account_id, name, currency, admission_epoch)
VALUES ($1, $2, $3, 'XTS', 1)
ON CONFLICT (tenant_id, account_id) DO UPDATE SET admission_epoch = accounts.admission_epoch;
