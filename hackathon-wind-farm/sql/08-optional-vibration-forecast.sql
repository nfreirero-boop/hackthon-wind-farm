-- Optional extension: forecast the failing turbine's vibration with IBM Granite (AI_FORECAST).
-- A temporary SELECT, like the lab's granite_tire_forecast.sql: run it once turbine_telemetry has about
-- 20 windows, read the forecast, then STOP the statement so it does not use compute.
--
-- It answers "when does vibration cross the alarm level?", which turns "a bearing is wearing" into a
-- deadline the planner can book a crew against. AI_FORECAST is an Early Access function.
-- The alarm level 7.0 mm/s is an assumption (ISO 10816 puts zone D, damage, near 7 for this machine class).
WITH windowed AS (
  SELECT
    window_start, window_end, window_time, turbine_id,
    AVG(vibration_mm_s) AS vibration_mm_s
  FROM TABLE(TUMBLE(TABLE `turbine_telemetry`, DESCRIPTOR(event_time), INTERVAL '20' SECOND))
  WHERE turbine_id = 'WT-07'
  GROUP BY window_start, window_end, window_time, turbine_id
),
forecasted AS (
  SELECT *,
    AI_FORECAST(vibration_mm_s, window_time,
      JSON_OBJECT('model' VALUE 'ttm', 'horizon' VALUE 15, 'minContextSize' VALUE 20, 'maxContextSize' VALUE 50, 'rmseWindowSize' VALUE 5))
      OVER (PARTITION BY turbine_id ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS forecast_result
  FROM windowed
)
SELECT
  turbine_id,
  window_time AS forecast_generated_at,
  vibration_mm_s AS current_vibration_mm_s,
  forecast_result.forecast[15].mean AS vibration_in_15_windows_mm_s,
  forecast_result.forecast[15].mean > 7.0 AS will_cross_alarm_level
FROM forecasted
WHERE CARDINALITY(forecast_result.forecast) > 0;
