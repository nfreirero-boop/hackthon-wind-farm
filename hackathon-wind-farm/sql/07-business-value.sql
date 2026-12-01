-- Step 4: business value. A plain query over maintenance_decisions, no extra pipeline: it turns the agent's
-- decisions into euros so the pitch can show money, not just a model.
--
-- The constants in `assumptions` are ASSUMPTIONS, not measurements. Replace them with your operator's
-- numbers and cite the source in the pitch. The defaults are order-of-magnitude figures for an onshore 3 MW turbine:
--   unplanned_failure_eur  gearbox replacement, emergency crane and about 3 weeks of lost output
--   planned_repair_eur     the same repair scheduled ahead, with the crane booked and a low-wind window chosen
--
-- One row per turbine the agent acted on. The saving counts once per turbine, not once per flagged window.
WITH assumptions AS (
  SELECT 450000 AS unplanned_failure_eur, 80000 AS planned_repair_eur
),
first_decision AS (
  SELECT turbine_id, MIN(window_time) AS first_flagged_at, COUNT(*) AS flagged_windows
  FROM `maintenance_decisions`
  WHERE action IN ('STOP_TURBINE', 'REDUCE_LOAD', 'ESCALATE')
  GROUP BY turbine_id
)
SELECT
  f.turbine_id,
  f.first_flagged_at,
  f.flagged_windows,
  a.unplanned_failure_eur,
  a.planned_repair_eur,
  a.unplanned_failure_eur - a.planned_repair_eur AS estimated_saving_eur
FROM first_decision f
CROSS JOIN assumptions a;
