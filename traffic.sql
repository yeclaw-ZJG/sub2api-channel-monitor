-- Only aggregate results leave PostgreSQL. Request identifiers are used inside this query.
WITH candidates AS (
    SELECT u.api_key_id, u.id AS source_id, u.created_at, false AS failed,
           CASE WHEN NULLIF(btrim(u.request_id),'') IS NOT NULL
                THEN 'r:'||btrim(u.request_id) ELSE 'usage:'||u.id::text END AS identity,
           CASE WHEN u.stream AND u.first_token_ms>=0 THEN u.first_token_ms END AS ttft,
           NULL::int AS http_code
      FROM public.usage_logs u
     WHERE u.created_at>=%(start)s AND u.created_at<%(end)s
       AND (%(group)s::bigint IS NULL OR u.group_id=%(group)s)
       AND (%(account)s::bigint IS NULL OR u.account_id=%(account)s)
       AND (%(model)s::text IS NULL OR
            COALESCE(NULLIF(u.upstream_model,''),NULLIF(u.model,''),u.requested_model)=%(model)s)
       AND COALESCE(u.request_type,0) NOT IN (4,6)
       AND COALESCE(u.user_agent,'')<>%(agent)s
       AND NOT COALESCE(u.api_key_id=ANY(%(excluded)s::bigint[]),false)
    UNION ALL
    SELECT e.api_key_id, e.id, e.created_at, true,
           CASE WHEN e.api_key_id IS NULL THEN 'error:'||e.id::text
                WHEN NULLIF(btrim(e.client_request_id),'') IS NOT NULL
                THEN 'r:client:'||btrim(e.client_request_id)
                WHEN NULLIF(btrim(e.request_id),'') IS NOT NULL
                THEN 'r:local:'||btrim(e.request_id)
                ELSE 'error:'||e.id::text END,
           NULL, COALESCE(NULLIF(e.status_code,0),e.upstream_status_code)
      FROM public.ops_error_logs e
     WHERE e.created_at>=%(start)s AND e.created_at<%(end)s
       AND (%(group)s::bigint IS NULL OR e.group_id=%(group)s)
       AND (%(account)s::bigint IS NULL OR e.account_id=%(account)s)
       AND (%(model)s::text IS NULL OR
            COALESCE(NULLIF(e.upstream_model,''),NULLIF(e.model,''),e.requested_model)=%(model)s)
       AND COALESCE(e.request_type,0) NOT IN (4,6)
       AND NOT COALESCE(e.is_count_tokens,false)
       AND NOT COALESCE(e.is_business_limited,false)
       AND COALESCE(e.user_agent,'')<>%(agent)s
       AND NOT COALESCE(e.api_key_id=ANY(%(excluded)s::bigint[]),false)
       AND (COALESCE(NULLIF(e.status_code,0),e.upstream_status_code) BETWEEN 500 AND 599
            OR COALESCE(NULLIF(e.status_code,0),e.upstream_status_code) IN (408,429))
), final AS (
    SELECT DISTINCT ON (api_key_id,identity) source_id,created_at,failed,ttft,http_code
      FROM candidates
     ORDER BY api_key_id,identity,failed ASC,created_at DESC,source_id DESC
), sampled AS (
    SELECT *, COUNT(*) OVER () AS all_requests FROM final
     ORDER BY created_at DESC,failed DESC,source_id DESC LIMIT %(limit)s
)
SELECT COALESCE(MAX(all_requests),0) AS window_requests,
       COUNT(*) AS total, COUNT(*) FILTER (WHERE failed) AS errors,
       COUNT(*) FILTER (WHERE http_code=429) AS limited,
       COUNT(*) FILTER (WHERE http_code IN (408,504)) AS timeouts,
       COUNT(ttft) AS timed, percentile_cont(0.5) WITHIN GROUP (ORDER BY ttft) AS median_ms
  FROM sampled;
