# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Excursion Fact
# MAGIC Uses gaps-and-islands logic to consolidate consecutive temperature violations.

spark.sql("CREATE SCHEMA IF NOT EXISTS main.coldchain360_gold")

spark.sql("""
CREATE OR REPLACE TABLE main.coldchain360_gold.fact_excursion AS
WITH violations AS (
  SELECT t.*,
         CASE WHEN temperature_c < min_temperature_c OR temperature_c > max_temperature_c
              THEN 1 ELSE 0 END AS is_violation
  FROM main.coldchain360_silver.telemetry t
  JOIN main.coldchain360_silver.shipment s USING (shipment_id)
),
marked AS (
  SELECT *,
         is_violation - lag(is_violation, 1, 0) OVER (
           PARTITION BY shipment_id, sensor_id ORDER BY event_ts
         ) AS violation_change
  FROM violations
),
islands AS (
  SELECT *,
         sum(CASE WHEN violation_change = 1 THEN 1 ELSE 0 END) OVER (
           PARTITION BY shipment_id, sensor_id ORDER BY event_ts
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
         ) AS island_id
  FROM marked
)
SELECT
  concat(shipment_id, '-', sensor_id, '-', island_id) AS excursion_id,
  shipment_id,
  sensor_id,
  min(event_ts) AS start_ts,
  max(event_ts) AS end_ts,
  count_if(is_violation = 1) AS violation_count,
  max(temperature_c) AS max_temperature_c,
  min(temperature_c) AS min_temperature_c,
  round(avg(temperature_c), 2) AS avg_temperature_c
FROM islands
WHERE is_violation = 1
GROUP BY shipment_id, sensor_id, island_id
""")
