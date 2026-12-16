INSERT INTO redis_invalidation_outbox (tenant_id, account_id, meter_id, reason, target_epoch)
VALUES ($1, $2, $3, $4, $5)
