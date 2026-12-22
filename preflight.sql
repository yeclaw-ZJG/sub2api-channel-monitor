-- Sub2API v0.2.32. Run with the same read-only role as the application.
-- Check column access without returning any traffic, account or user rows.
-- psql -X -v ON_ERROR_STOP=1 -f preflight.sql
BEGIN TRANSACTION READ ONLY;
SET LOCAL lock_timeout = '3s';
SET LOCAL statement_timeout = '10s';

SELECT id, api_key_id, created_at, request_id, account_id, group_id, upstream_model, model,
       requested_model, user_agent, request_type, stream, first_token_ms
  FROM public.usage_logs WHERE false;

SELECT id, api_key_id, created_at, request_id, client_request_id, account_id, group_id,
       upstream_model, model, requested_model, user_agent, request_type, status_code,
       upstream_status_code, is_business_limited, is_count_tokens
  FROM public.ops_error_logs WHERE false;

SELECT id, status, deleted_at
  FROM public.groups WHERE false;

SELECT id, status, deleted_at
  FROM public.accounts WHERE false;

SELECT 'READY' AS column_access;
ROLLBACK;
