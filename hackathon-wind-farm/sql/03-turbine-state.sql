-- Step 1: turn raw readings into turbine health. Averages each turbine's readings over 20 s windows and
-- runs three detectors (Confluent Intelligence AI/ML Functions):
--   vibration_anomaly, oil_temp_anomaly   ML_DETECT_ANOMALIES (ARIMA), one per signal, like the lab's car_state
--   multivariate_anomaly                  ML_DETECT_ANOMALIES_ROBUST (MAD, Open Preview) on vibration and oil
--                                         temperature TOGETHER, so it notices when the two drift as a pair
--
-- Run it BEFORE starting turbine_sim.py: the detectors need 12 windows (minTrainingSize / window) of normal
-- readings before the fault begins (35% into the run).
--
-- Wind swings move power and, a little, vibration. Each detector learns that normal range per turbine,
-- so only a drift outside it is flagged.
CREATE TABLE `turbine_state` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
WITH windowed AS (
  SELECT
    window_start, window_end, window_time, turbine_id,
    MAX(site) AS site,
    AVG(wind_speed_ms) AS wind_speed_ms,
    AVG(power_kw) AS power_kw,
    AVG(gearbox_oil_temp_c) AS gearbox_oil_temp_c,
    AVG(vibration_mm_s) AS vibration_mm_s,
    AVG(nacelle_temp_c) AS nacelle_temp_c
  FROM TABLE(TUMBLE(TABLE `turbine_telemetry`, DESCRIPTOR(event_time), INTERVAL '20' SECOND))
  GROUP BY window_start, window_end, window_time, turbine_id
),
anomaly AS (
  SELECT *,
    ML_DETECT_ANOMALIES(vibration_mm_s, window_time,
      JSON_OBJECT('minTrainingSize' VALUE 12, 'maxTrainingSize' VALUE 50, 'confidencePercentage' VALUE 99.99, 'enableStl' VALUE FALSE))
      OVER (PARTITION BY turbine_id ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS vibration_result,
    ML_DETECT_ANOMALIES(gearbox_oil_temp_c, window_time,
      JSON_OBJECT('minTrainingSize' VALUE 12, 'maxTrainingSize' VALUE 50, 'confidencePercentage' VALUE 99.99, 'enableStl' VALUE FALSE))
      OVER (PARTITION BY turbine_id ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS oil_temp_result,
    ML_DETECT_ANOMALIES_ROBUST(ROW(vibration_mm_s, gearbox_oil_temp_c), window_time,
      JSON_OBJECT('window' VALUE 12, 'threshold' VALUE 4.0))
      OVER (PARTITION BY turbine_id ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS multivariate_result
  FROM windowed
)
SELECT
  turbine_id, site, CAST(window_time AS TIMESTAMP(3)) AS window_time,
  wind_speed_ms, power_kw, gearbox_oil_temp_c, vibration_mm_s, nacelle_temp_c,
  -- Only high readings are a fault; an unusually low one is just a calm moment.
  COALESCE(vibration_result.is_anomaly AND vibration_result.actual_value > vibration_result.upper_bound, FALSE) AS vibration_anomaly,
  COALESCE(oil_temp_result.is_anomaly AND oil_temp_result.actual_value > oil_temp_result.upper_bound, FALSE) AS oil_temp_anomaly,
  COALESCE(multivariate_result.is_anomaly, FALSE) AS multivariate_anomaly,
  vibration_result.upper_bound AS vibration_expected_max,
  oil_temp_result.upper_bound AS oil_temp_expected_max
FROM anomaly;
