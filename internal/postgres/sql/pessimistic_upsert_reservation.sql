INSERT INTO reservations (
	tenant_id, reservation_id, account_id, meter_id, reserved_amount, status, expires_at
) VALUES ($1, $2, $3, $4, $5, 'COMMITTED', NOW() + INTERVAL '24 hours')
ON CONFLICT (tenant_id, reservation_id)
DO UPDATE SET
	account_id = EXCLUDED.account_id,
	meter_id = EXCLUDED.meter_id,
	status = 'COMMITTED',
	reserved_amount = EXCLUDED.reserved_amount,
	expires_at = EXCLUDED.expires_at
