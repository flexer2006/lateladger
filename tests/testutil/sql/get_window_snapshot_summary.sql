SELECT total_amount, payload_checksum
FROM window_snapshots
WHERE tenant_id = $1 AND window_id = $2
LIMIT 1;
