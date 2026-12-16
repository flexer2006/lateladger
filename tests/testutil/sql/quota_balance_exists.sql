SELECT EXISTS(
    SELECT 1 FROM quota_balances
    WHERE tenant_id = $1 AND account_id = $2 AND meter_id = $3
);
