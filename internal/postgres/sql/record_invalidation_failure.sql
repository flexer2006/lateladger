UPDATE redis_invalidation_outbox
SET attempts = attempts + 1, last_error = $3
WHERE tenant_id = $1 AND outbox_id = $2 AND status = 'PENDING'
