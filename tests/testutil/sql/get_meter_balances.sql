SELECT qb.meter_id,
       coalesce(qb.allocated_amount, 0),
       coalesce(qb.consumed_amount, 0),
       coalesce(m.allow_overage, false)
FROM quota_balances qb
LEFT JOIN meters m ON qb.tenant_id = m.tenant_id AND qb.meter_id = m.meter_id
WHERE qb.tenant_id = $1 AND qb.account_id = $2;
