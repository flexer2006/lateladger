SELECT a.admission_epoch,
       coalesce(max(qb.allocated_amount), 0),
       coalesce(sum(qb.consumed_amount), 0),
       coalesce(bool_or(m.allow_overage), false)
FROM accounts a
LEFT JOIN quota_balances qb ON a.tenant_id = qb.tenant_id AND a.account_id = qb.account_id
LEFT JOIN meters m ON a.tenant_id = m.tenant_id AND qb.meter_id = m.meter_id
WHERE a.tenant_id = $1 AND a.account_id = $2
GROUP BY a.admission_epoch;
