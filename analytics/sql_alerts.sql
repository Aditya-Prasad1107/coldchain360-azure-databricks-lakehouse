-- Temperature excursion alert
SELECT
  'TEMPERATURE_EXCURSION' AS alert_type,
  shipment_id,
  sensor_id,
  start_ts,
  end_ts,
  max_temperature_c,
  violation_count
FROM main.coldchain360_gold.fact_excursion
WHERE end_ts >= current_timestamp() - INTERVAL 24 HOURS;

-- SLA breach alert
SELECT
  'SLA_BREACH' AS alert_type,
  shipment_id,
  expected_arrival_ts,
  actual_arrival_ts,
  variance_hours
FROM main.coldchain360_gold.fact_shipment_sla
WHERE sla_status = 'BREACHED';
