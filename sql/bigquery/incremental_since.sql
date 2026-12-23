-- The first date an incremental silver build recomputes (runner.incremental_since locally).
-- NULL means the caller rebuilds the model whole, exactly as runner.incremental_since returns
-- None: there is no successful build yet, or the model's config tables changed since it (@inputs,
-- the hash runner.inputs_fingerprint computes, differs from the one the build logged). Reading the run log instead of bronze avoids scanning
-- bronze for recent _loaded_at (bronze is partitioned by data date, not by load time); the run
-- log itself is small and is read whole.
-- A run's row may become readable after its stamp, so the read starts a little before the last
-- build (runner.LOG_LAG); merging a window twice changes nothing.
-- Parameters: @model STRING, @inputs STRING, @as_of DATE, @lookback_days INT64,
-- @collectors ARRAY<STRING>.
WITH last_build AS (
    SELECT
        MAX(_loaded_at) AS built_at,
        ARRAY_AGG(STRUCT(inputs) ORDER BY _loaded_at DESC LIMIT 1)[SAFE_OFFSET(0)].inputs AS inputs
    FROM ops.build_log
    WHERE as_of >= DATE_SUB(@as_of, INTERVAL 400 DAY) AND model = @model AND status = 'built'
),
rewritten AS (
    SELECT MIN(window_start) AS earliest
    FROM ops.run_log, last_build
    WHERE _loaded_at >= TIMESTAMP_SUB(last_build.built_at, INTERVAL 30 MINUTE)
      AND account_id IS NULL
      AND status IN ('succeeded', 'partial')
      AND collector IN UNNEST(@collectors)
)
SELECT
    IF(last_build.built_at IS NULL OR last_build.inputs IS DISTINCT FROM @inputs, NULL,
       LEAST(DATE_SUB(@as_of, INTERVAL @lookback_days DAY), COALESCE(earliest, DATE '9999-12-31'))) AS since
FROM rewritten, last_build;
