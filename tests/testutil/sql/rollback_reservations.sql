UPDATE reservations
SET status = 'RELEASED'
WHERE tenant_id = $1 AND account_id = $2 AND status = 'COMMITTED';
