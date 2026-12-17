# Databricks notebook source
dbutils.widgets.text("catalog", "cc_dev", "Target Unity Catalog")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.fact_excursion AS
WITH telemetry_normalized AS (
    SELECT
        *,
        regexp_replace(vehicle_id, '^VEH-', 'V') AS norm_vehicle_id
    FROM {catalog}.silver.telemetry_clean
),
vehicle_latest_shipment AS (
    SELECT
        vehicle_id,
        shipment_id,
        sku,
        quantity_units,
        ROW_NUMBER() OVER (PARTITION BY vehicle_id ORDER BY planned_departure DESC) AS rn
    FROM {catalog}.silver.shipments_silver
),
telemetry_enriched AS (
    SELECT
        t.event_id,
        t.norm_vehicle_id AS vehicle_id,
        t.sensor_id,
        t.event_ts,
        t.temperature_c,
        t.door_open,
        t.compressor_status,
        COALESCE(s.shipment_id, vls.shipment_id) AS shipment_id,
        COALESCE(s.sku, vls.sku) AS sku,
        COALESCE(s.quantity_units, vls.quantity_units) AS quantity_units
    FROM telemetry_normalized t
    LEFT JOIN {catalog}.silver.shipments_silver s
        ON t.norm_vehicle_id = s.vehicle_id
        AND t.event_ts BETWEEN s.planned_departure AND s.planned_arrival
    LEFT JOIN vehicle_latest_shipment vls
        ON t.norm_vehicle_id = vls.vehicle_id
        AND vls.rn = 1
),
point_in_time_product AS (
    -- Step 1a: Point-in-Time Join to SCD2 products_silver & flag out-of-range rows (1 vs 0)
    SELECT
        te.*,
        p.product_name,
        p.category,
        p.min_temp_c,
        p.max_temp_c,
        p.unit_cost_inr,
        p.max_excursion_min,
        CASE
            WHEN te.temperature_c > p.max_temp_c OR te.temperature_c < p.min_temp_c THEN 1
            ELSE 0
        END AS is_out_of_range
    FROM telemetry_enriched te
    INNER JOIN {catalog}.silver.products_silver p
        ON te.sku = p.sku
        AND te.event_ts >= p.__START_AT
        AND (te.event_ts < p.__END_AT OR p.__END_AT IS NULL)
),
islands AS (
    -- Step 1b & 2: Spot 0 -> 1 breakpoints with LAG and allocate island_id via running SUM
    SELECT
        *,
        SUM(
            CASE
                WHEN is_out_of_range = 1
                     AND LAG(is_out_of_range, 1, 0) OVER (
                         PARTITION BY vehicle_id, shipment_id
                         ORDER BY event_ts
                     ) = 0
                THEN 1
                ELSE 0
            END
        ) OVER (
            PARTITION BY vehicle_id, shipment_id
            ORDER BY event_ts
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS island_id
    FROM point_in_time_product
)
-- Step 3: Filter to breach rows (1), collapse each island into 1 incident row, & value spoilage
SELECT
    concat(shipment_id, '-EXC-', lpad(cast(island_id AS STRING), 3, '0')) AS excursion_id,
    CAST(date_format(MIN(event_ts), 'yyyyMMdd') AS INT) AS date_key,
    shipment_id,
    vehicle_id,
    MAX(sensor_id) AS sensor_id,
    sku,
    MAX(product_name) AS product_name,
    MAX(category) AS category,
    MIN(event_ts) AS start_ts,
    MAX(event_ts) AS end_ts,
    GREATEST(
        5.0,
        ROUND((unix_timestamp(MAX(event_ts)) - unix_timestamp(MIN(event_ts))) / 60.0, 2)
    ) AS duration_min,
    COUNT(*) AS reading_count,
    MAX(temperature_c) AS peak_temp_c,
    MIN(temperature_c) AS min_observed_temp_c,
    MAX(max_temp_c) AS allowed_max_temp_c,
    MIN(min_temp_c) AS allowed_min_temp_c,
    MAX(max_excursion_min) AS max_allowed_excursion_min,
    CASE
        WHEN MAX(temperature_c) > MAX(max_temp_c) THEN 'HIGH_TEMP'
        ELSE 'LOW_TEMP'
    END AS excursion_type,
    MAX(CASE WHEN door_open THEN 1 ELSE 0 END) = 1 AS had_door_open,
    MAX(CASE WHEN compressor_status = 'FAULT' THEN 1 ELSE 0 END) = 1 AS had_compressor_fault,
    CASE
        WHEN GREATEST(5.0, (unix_timestamp(MAX(event_ts)) - unix_timestamp(MIN(event_ts))) / 60.0) > MAX(max_excursion_min)
             OR MAX(temperature_c) > (MAX(max_temp_c) + 4.0)
        THEN TRUE
        ELSE FALSE
    END AS is_spoilage_breach,
    MAX(quantity_units) AS affected_units,
    MAX(unit_cost_inr) AS unit_cost_inr_at_event,
    CASE
        WHEN GREATEST(5.0, (unix_timestamp(MAX(event_ts)) - unix_timestamp(MIN(event_ts))) / 60.0) > MAX(max_excursion_min)
             OR MAX(temperature_c) > (MAX(max_temp_c) + 4.0)
        THEN ROUND(MAX(quantity_units) * MAX(unit_cost_inr), 2)
        ELSE 0.00
    END AS spoiled_value_inr
FROM islands
WHERE is_out_of_range = 1
GROUP BY shipment_id, vehicle_id, sku, island_id
""")

print("Created cc_dev.gold.fact_excursion!")
