SELECT
	COALESCE((SELECT remaining_amount FROM quota_balances WHERE tenant_id = $1 AND account_id = $2 AND meter_id = $3), 0),
	COALESCE((SELECT admission_epoch FROM accounts WHERE tenant_id = $1 AND account_id = $2), 1)