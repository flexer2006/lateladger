SELECT tenant_id, account_id, meter_id, allocated_amount, consumed_amount, remaining_amount, version, updated_at
FROM quota_balances
WHERE tenant_id = $1 AND account_id = $2 AND ($3 = '' OR meter_id = $3)
ORDER BY meter_id
LIMIT 1
