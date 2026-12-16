SELECT status
FROM billing_windows
WHERE tenant_id = $1
  AND window_id = $2
FOR UPDATE
