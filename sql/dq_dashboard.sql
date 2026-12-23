-- Queries for a data-quality dashboard (Databricks SQL / AI/BI dashboard).
-- Replace workspace.taxi with your <catalog>.<schema>.

-- 1. Latest run at a glance: did anything fail or get quarantined?
SELECT status, count(*) AS checks, sum(failed_rows) AS rows_affected
FROM workspace.taxi.dq_results
WHERE run_id = (SELECT max_by(run_id, run_ts) FROM workspace.taxi.dq_results)
GROUP BY status;

-- 2. Quarantine rate per service and month (latest run that touched each month).
SELECT service, source_month, round(100 * failed_rows / total_rows, 2) AS quarantined_pct, total_rows
FROM workspace.taxi.dq_results
WHERE check_name = '_quarantined_rows'
QUALIFY row_number() OVER (PARTITION BY service, source_month ORDER BY run_ts DESC) = 1
ORDER BY source_month, service;

-- 3. Which rules catch the most rows (latest result per service-month).
SELECT check_name, severity, sum(failed_rows) AS rows_caught
FROM workspace.taxi.dq_results
WHERE severity IN ('quarantine', 'warn')
QUALIFY row_number() OVER (PARTITION BY service, source_month, check_name ORDER BY run_ts DESC) = 1
GROUP BY ALL
ORDER BY rows_caught DESC;

-- 4. Run history: when did a gate stop a run?
SELECT run_id, min(run_ts) AS run_ts, count_if(status = 'fail') AS failed_checks
FROM workspace.taxi.dq_results
GROUP BY run_id
ORDER BY run_ts DESC;
