SELECT COALESCE(current_setting('app.current_tenant_id', true), ''),
       COALESCE(current_setting('app.current_traceparent', true), '')
