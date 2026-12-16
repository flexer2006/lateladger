INSERT INTO tenants (tenant_id, name, status)
VALUES ($1, $2, 'ACTIVE')
ON CONFLICT (tenant_id) DO UPDATE SET name = EXCLUDED.name;
