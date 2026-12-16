UPDATE reservations
SET status = 'SETTLED', settled_at = NOW()
WHERE tenant_id = $1 AND reservation_id = $2 AND ($3 = '' OR account_id = $3) AND status = 'COMMITTED'
