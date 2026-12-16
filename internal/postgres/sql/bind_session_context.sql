SELECT set_config('app.current_tenant_id', $1, true), set_config('app.current_traceparent', $2, true)
