-- Step 3: run the agent on every flagged window and keep its decisions.
-- AI_RUN_AGENT can't run inside a materialized table when the agent has tools, hence CREATE TABLE plus INSERT
-- (the airline lab does the same). Run the CREATE TABLE first, then the INSERT, which keeps running.
CREATE TABLE IF NOT EXISTS `maintenance_decisions` (
  `turbine_id` STRING,
  `site` STRING,
  `window_time` TIMESTAMP(3),
  `power_kw` DOUBLE,
  `vibration_mm_s` DOUBLE,
  `gearbox_oil_temp_c` DOUBLE,
  `vibration_anomaly` BOOLEAN,
  `oil_temp_anomaly` BOOLEAN,
  `multivariate_anomaly` BOOLEAN,
  `action` STRING,
  `crew` STRING,
  `part` STRING,
  `start_in_hours` INT,
  `reason` STRING,
  `raw_response` STRING,
  `decided_at` TIMESTAMP(3)
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted');

INSERT INTO `maintenance_decisions`
SELECT
  s.turbine_id, s.site, s.window_time, s.power_kw, s.vibration_mm_s, s.gearbox_oil_temp_c,
  s.vibration_anomaly, s.oil_temp_anomaly, s.multivariate_anomaly,
  TRIM(REGEXP_EXTRACT(r.response, 'ACTION=([A-Z_]+)', 1)) AS action,
  NULLIF(TRIM(REGEXP_EXTRACT(r.response, 'CREW=([A-Z-]+)', 1)), 'NONE') AS crew,
  NULLIF(TRIM(REGEXP_EXTRACT(r.response, 'PART=([A-Z-]+)', 1)), 'NONE') AS part,
  TRY_CAST(REGEXP_EXTRACT(r.response, 'START_IN_HOURS=([0-9]+)', 1) AS INT) AS start_in_hours,
  TRIM(REGEXP_EXTRACT(r.response, 'REASON=([^\n]+)', 1)) AS reason,
  r.response AS raw_response,
  CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS decided_at
FROM `turbine_state` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ s,
LATERAL TABLE(AI_RUN_AGENT(
  'maintenance_agent',
  CONCAT(
    'turbine_id=', s.turbine_id,
    '; site=', s.site,
    '; power_kw=', CAST(ROUND(s.power_kw, 0) AS STRING),
    '; vibration_mm_s=', CAST(ROUND(s.vibration_mm_s, 2) AS STRING),
    '; vibration_expected_max=', CAST(ROUND(s.vibration_expected_max, 2) AS STRING),
    '; vibration_anomaly=', CAST(s.vibration_anomaly AS STRING),
    '; gearbox_oil_temp_c=', CAST(ROUND(s.gearbox_oil_temp_c, 1) AS STRING),
    '; oil_temp_expected_max=', CAST(ROUND(s.oil_temp_expected_max, 1) AS STRING),
    '; oil_temp_anomaly=', CAST(s.oil_temp_anomaly AS STRING),
    '; multivariate_anomaly=', CAST(s.multivariate_anomaly AS STRING),
    '; resources_query=SELECT * FROM `maintenance_resources` ORDER BY as_of DESC LIMIT 30'
  ),
  CONCAT(s.turbine_id, '@', CAST(s.window_time AS STRING))
)) AS r(agent_status, response)
WHERE s.vibration_anomaly OR s.oil_temp_anomaly OR s.multivariate_anomaly;
