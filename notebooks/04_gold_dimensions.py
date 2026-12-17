# Databricks notebook source
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "cc_dev", "Target Unity Catalog")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

# 1. DIM_DATE (Calendar Dimension covering Nov 2026 - Jan 2027)
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.dim_date AS
WITH date_spine AS (
    SELECT explode(sequence(DATE '2026-11-01', DATE '2027-01-31', INTERVAL 1 DAY)) AS full_date
)
SELECT
    CAST(date_format(full_date, 'yyyyMMdd') AS INT) AS date_key,
    full_date,
    YEAR(full_date) AS year,
    QUARTER(full_date) AS quarter,
    MONTH(full_date) AS month,
    date_format(full_date, 'MMMM') AS month_name,
    DAY(full_date) AS day_of_month,
    DAYOFWEEK(full_date) AS day_of_week,
    date_format(full_date, 'EEEE') AS day_name,
    CASE WHEN DAYOFWEEK(full_date) IN (1, 7) THEN TRUE ELSE FALSE END AS is_weekend
FROM date_spine
""")
print("Created dim_date")

# COMMAND ----------

# 2. DIM_PRODUCT (Current Active Products from SCD2 products_silver)
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.dim_product AS
SELECT
    sku,
    product_name,
    category,
    min_temp_c,
    max_temp_c,
    unit_cost_inr,
    max_excursion_min,
    updated_at AS effective_from
FROM {catalog}.silver.products_silver
WHERE __END_AT IS NULL
""")
print("Created dim_product")

# COMMAND ----------

# 3. DIM_FACILITY (SCD1 facilities_silver)
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.dim_facility AS
SELECT
    facility_id,
    facility_name,
    facility_type,
    city,
    lat,
    lon,
    storage_capacity_units,
    manager_name,
    updated_at
FROM {catalog}.silver.facilities_silver
""")
print("Created dim_facility")

# COMMAND ----------

# 4. DIM_VEHICLE (Current Active Fleet from SCD2 vehicles_silver)
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.dim_vehicle AS
SELECT
    vehicle_id,
    reg_no,
    carrier_name,
    reefer_model,
    sensor_id,
    last_calibration_date,
    status AS vehicle_status,
    updated_at AS effective_from
FROM {catalog}.silver.vehicles_silver
WHERE __END_AT IS NULL
""")
print("Created dim_vehicle")


# COMMAND ----------

# 5. DIM_VEHICLE_SENSOR_TRUST (Sensor Health & Calibration Reliability Scoring)
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.dim_vehicle_sensor_trust AS
WITH telemetry_stats AS (
    SELECT
        vehicle_id,
        COUNT(*) AS total_readings,
        SUM(CASE WHEN temperature_c < -40.0 OR temperature_c > 60.0 THEN 1 ELSE 0 END) AS outlier_temp_readings,
        SUM(CASE WHEN battery_v < 12.0 THEN 1 ELSE 0 END) AS low_battery_readings,
        ROUND(AVG(battery_v), 2) AS avg_battery_v
    FROM {catalog}.silver.telemetry_clean
    GROUP BY vehicle_id
),
scored AS (
    SELECT
        v.vehicle_id,
        v.sensor_id,
        v.reefer_model,
        v.carrier_name,
        v.last_calibration_date,
        DATEDIFF(DATE '2026-12-17', v.last_calibration_date) AS days_since_calibration,
        COALESCE(t.total_readings, 0) AS total_readings,
        COALESCE(t.outlier_temp_readings, 0) AS outlier_temp_readings,
        COALESCE(t.low_battery_readings, 0) AS low_battery_readings,
        t.avg_battery_v,
        -- Start at 100, deduct points for overdue calibration (>180 days), outlier spikes, and low battery
        GREATEST(
            0,
            100
            - CASE
                WHEN DATEDIFF(DATE '2026-12-17', v.last_calibration_date) > 365 THEN 35
                WHEN DATEDIFF(DATE '2026-12-17', v.last_calibration_date) > 180 THEN 20
                WHEN DATEDIFF(DATE '2026-12-17', v.last_calibration_date) > 90  THEN 10
                ELSE 0
              END
            - (COALESCE(t.outlier_temp_readings, 0) * 15)
            - (COALESCE(t.low_battery_readings, 0) * 5)
        ) AS trust_score
    FROM {catalog}.gold.dim_vehicle v
    LEFT JOIN telemetry_stats t
        ON v.vehicle_id = t.vehicle_id
)
SELECT
    *,
    CASE
        WHEN trust_score >= 85 THEN 'HIGH'
        WHEN trust_score >= 65 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS trust_tier
FROM scored
""")
print("Created dim_vehicle_sensor_trust")