-- 1. Shipments with temperature excursions
SELECT
  f.shipment_id,
  f.sensor_id,
  f.start_ts,
  f.end_ts,
  f.max_temperature_c,
  f.min_temperature_c,
  f.violation_count
FROM main.coldchain360_gold.fact_excursion f
ORDER BY f.start_ts DESC;

-- 2. Shipment-level SLA summary
SELECT
  shipment_id,
  sla_status,
  departure_ts,
  expected_arrival_ts,
  actual_arrival_ts,
  variance_hours
FROM main.coldchain360_gold.fact_shipment_sla
ORDER BY expected_arrival_ts;

-- 3. Latest reading per shipment
WITH ranked AS (
  SELECT *,
         row_number() OVER (PARTITION BY shipment_id ORDER BY event_ts DESC) AS rn
  FROM main.coldchain360_gold.fact_telemetry
)
SELECT telemetry_id, shipment_id, sensor_id, event_ts, temperature_c, battery_pct
FROM ranked
WHERE rn = 1;
