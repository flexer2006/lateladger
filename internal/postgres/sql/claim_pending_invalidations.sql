SELECT outbox_id, tenant_id, account_id, meter_id, reason, target_epoch, attempts, created_at
FROM redis_invalidation_outbox
WHERE tenant_id = $1 AND status = 'PENDING'
ORDER BY attempts ASC, created_at ASC
LIMIT $2
FOR UPDATE SKIP LOCKED
