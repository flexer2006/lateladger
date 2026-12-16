INSERT INTO window_seals (
	tenant_id, window_id, meter_id, event_count, total_microunits,
	seal_sha256, sealed_by, closed_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
