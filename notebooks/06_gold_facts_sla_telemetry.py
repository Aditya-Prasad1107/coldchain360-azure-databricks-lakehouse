# Databricks notebook source
# MAGIC %md
# MAGIC # Gold SLA and Telemetry Facts
# MAGIC Produces shipment SLA outcomes and one-row-per-reading telemetry facts.

spark.sql("CREATE SCHEMA IF NOT EXISTS main.coldchain360_gold")

spark.sql("""
CREATE OR REPLACE TABLE main.coldchain360_gold.fact_telemetry AS
SELECT
  telemetry_id,
  shipment_id,
  sensor_id,
  event_ts,
  temperature_c,
  humidity_pct,
  battery_pct,
  latitude,
  longitude,
  ingestion_ts
FROM main.coldchain360_silver.telemetry
""")

spark.sql("""
CREATE OR REPLACE TABLE main.coldchain360_gold.fact_shipment_sla AS
SELECT
  shipment_id,
  departure_ts,
  expected_arrival_ts,
  actual_arrival_ts,
  CASE
    WHEN actual_arrival_ts IS NULL THEN 'OPEN'
    WHEN actual_arrival_ts <= expected_arrival_ts THEN 'MET'
    ELSE 'BREACHED'
  END AS sla_status,
  CASE
    WHEN actual_arrival_ts IS NULL THEN NULL
    ELSE round((unix_timestamp(actual_arrival_ts) - unix_timestamp(expected_arrival_ts)) / 3600, 2)
  END AS variance_hours
FROM main.coldchain360_silver.shipment
""")
