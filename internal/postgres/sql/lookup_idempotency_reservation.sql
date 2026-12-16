SELECT account_id, meter_id, reserved_amount, status
FROM reservations
WHERE tenant_id = $1 AND reservation_id = $2 AND status IN ('COMMITTED', 'SETTLED')
LIMIT 1
