INSERT INTO schema_migrations (version, name, checksum)
VALUES ($1, $2, $3)
ON CONFLICT (version) DO NOTHING
