UPDATE redis_invalidation_outbox
SET status = 'PROCESSED', processed_at = NOW(), last_error = NULL
WHERE tenant_id = $1 AND outbox_id = $2
