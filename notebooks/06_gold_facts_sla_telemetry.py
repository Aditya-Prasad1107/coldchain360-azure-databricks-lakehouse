# Databricks notebook source
dbutils.widgets.text("catalog", "cc_dev", "Target Unity Catalog")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

catalog = "cc_dev"

# ==============================================================================
# 1. FACT_SHIPMENT_SLA (End-to-End Shipment Delivery Timeliness & Cold-Chain SLA)
# ==============================================================================
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.fact_shipment_sla AS
WITH carrier_milestones AS (
    SELECT
        shipment_id,
        MAX(carrier_name) AS carrier_name,
        MIN(CASE WHEN event_type IN ('PICKED_UP', 'PICKUP', 'DEPARTED') THEN event_ts END) AS actual_pickup_ts,
        MAX(CASE WHEN event_type IN ('DELIVERED', 'DELIVERY') THEN event_ts END) AS actual_delivery_ts,
        MAX(pod_condition) AS pod_condition,
        MAX(pod_received_by) AS pod_received_by,
        MAX(pod_signature_url) AS pod_signature_url,
        MAX(pod_units_received) AS pod_units_received,
        COUNT(*) AS milestone_event_count
    FROM {catalog}.silver.carrier_events_clean
    GROUP BY shipment_id
),
shipment_excursions AS (
    SELECT
        shipment_id,
        COUNT(*) AS excursion_count,
        SUM(CASE WHEN is_spoilage_breach THEN 1 ELSE 0 END) AS spoilage_breach_count,
        ROUND(SUM(duration_min), 2) AS total_excursion_min,
        MAX(peak_temp_c) AS worst_temp_c,
        ROUND(SUM(spoiled_value_inr), 2) AS spoiled_value_inr
    FROM {catalog}.gold.fact_excursion
    GROUP BY shipment_id
)
SELECT
    s.shipment_id,
    CAST(date_format(s.planned_departure, 'yyyyMMdd') AS INT) AS departure_date_key,
    CAST(date_format(s.planned_arrival, 'yyyyMMdd') AS INT) AS arrival_date_key,
    s.origin_facility_id,
    orig.facility_name AS origin_facility_name,
    orig.city AS origin_city,
    s.dest_facility_id,
    dest.facility_name AS dest_facility_name,
    dest.city AS dest_city,
    s.vehicle_id,
    v.carrier_name,
    s.sku,
    p.product_name,
    p.category,
    s.quantity_units,
    ROUND(s.quantity_units * p.unit_cost_inr, 2) AS shipment_value_inr,
    s.status AS current_status,
    s.planned_departure,
    cm.actual_pickup_ts,
    s.planned_arrival,
    cm.actual_delivery_ts,
    -- Delay in minutes (positive = late, negative = early, NULL = not yet delivered)
    CASE
        WHEN cm.actual_delivery_ts IS NOT NULL
        THEN ROUND((unix_timestamp(cm.actual_delivery_ts) - unix_timestamp(s.planned_arrival)) / 60.0, 1)
        ELSE NULL
    END AS arrival_delay_min,
    -- On-Time Delivery flag (30-min grace window)
    CASE
        WHEN cm.actual_delivery_ts IS NULL THEN NULL
        WHEN (unix_timestamp(cm.actual_delivery_ts) - unix_timestamp(s.planned_arrival)) / 60.0 <= 30.0 THEN TRUE
        ELSE FALSE
    END AS is_on_time,
    COALESCE(se.excursion_count, 0) AS excursion_count,
    COALESCE(se.spoilage_breach_count, 0) AS spoilage_breach_count,
    COALESCE(se.total_excursion_min, 0.0) AS total_excursion_min,
    se.worst_temp_c,
    COALESCE(se.spoiled_value_inr, 0.00) AS spoiled_value_inr,
    CASE WHEN COALESCE(se.spoilage_breach_count, 0) = 0 THEN TRUE ELSE FALSE END AS is_cold_chain_compliant,
    -- Overall SLA Met: Delivered on time AND zero cold-chain spoilage breaches
    CASE
        WHEN cm.actual_delivery_ts IS NOT NULL
             AND (unix_timestamp(cm.actual_delivery_ts) - unix_timestamp(s.planned_arrival)) / 60.0 <= 30.0
             AND COALESCE(se.spoilage_breach_count, 0) = 0
        THEN TRUE
        WHEN cm.actual_delivery_ts IS NULL THEN NULL
        ELSE FALSE
    END AS is_sla_met,
    cm.pod_condition,
    cm.pod_received_by,
    cm.pod_signature_url,
    cm.pod_units_received,
    w.max_temp_c AS dest_weather_max_temp_c,
    COALESCE(w.is_heatwave, FALSE) AS dest_had_heatwave
FROM {catalog}.silver.shipments_silver s
LEFT JOIN {catalog}.gold.dim_facility orig
    ON s.origin_facility_id = orig.facility_id
LEFT JOIN {catalog}.gold.dim_facility dest
    ON s.dest_facility_id = dest.facility_id
LEFT JOIN {catalog}.gold.dim_vehicle v
    ON s.vehicle_id = v.vehicle_id
LEFT JOIN {catalog}.gold.dim_product p
    ON s.sku = p.sku
LEFT JOIN carrier_milestones cm
    ON s.shipment_id = cm.shipment_id
LEFT JOIN shipment_excursions se
    ON s.shipment_id = se.shipment_id
LEFT JOIN {catalog}.silver.weather_clean w
    ON dest.city = w.city
    AND DATE(s.planned_arrival) = w.weather_date
""")
print("Created cc_dev.gold.fact_shipment_sla")

# COMMAND ----------

# ==============================================================================
# 2. FACT_TELEMETRY_5MIN (5-Minute Tumbling Window Sensor Aggregations)
# ==============================================================================
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.fact_telemetry_5min AS
WITH norm_telemetry AS (
    SELECT
        regexp_replace(vehicle_id, '^VEH-', 'V') AS vehicle_id,
        sensor_id,
        event_ts,
        temperature_c,
        humidity_pct,
        door_open,
        compressor_status,
        battery_v
    FROM {catalog}.silver.telemetry_clean
)
SELECT
    vehicle_id,
    MAX(sensor_id) AS sensor_id,
    CAST(date_format(window.start, 'yyyyMMdd') AS INT) AS date_key,
    window.start AS window_start_ts,
    window.end AS window_end_ts,
    COUNT(*) AS ping_count,
    ROUND(AVG(temperature_c), 2) AS avg_temp_c,
    MIN(temperature_c) AS min_temp_c,
    MAX(temperature_c) AS max_temp_c,
    ROUND(AVG(humidity_pct), 1) AS avg_humidity_pct,
    SUM(CASE WHEN door_open THEN 1 ELSE 0 END) AS door_open_events,
    SUM(CASE WHEN compressor_status = 'FAULT' THEN 1 ELSE 0 END) AS compressor_fault_events,
    ROUND(AVG(battery_v), 2) AS avg_battery_v
FROM norm_telemetry
GROUP BY vehicle_id, window(event_ts, '5 minutes')
""")
print("Created cc_dev.gold.fact_telemetry_5min")

# COMMAND ----------

# ==============================================================================
# 3. REFRESH DIM_VEHICLE_SENSOR_TRUST (Align VEH-001 -> V001 so all 40 trucks link)
# ==============================================================================
spark.sql(f"""
CREATE OR REPLACE TABLE {catalog}.gold.dim_vehicle_sensor_trust AS
WITH telemetry_stats AS (
    SELECT
        regexp_replace(vehicle_id, '^VEH-', 'V') AS vehicle_id,
        COUNT(*) AS total_readings,
        SUM(CASE WHEN temperature_c < -40.0 OR temperature_c > 60.0 THEN 1 ELSE 0 END) AS outlier_temp_readings,
        SUM(CASE WHEN battery_v < 12.0 THEN 1 ELSE 0 END) AS low_battery_readings,
        ROUND(AVG(battery_v), 2) AS avg_battery_v
    FROM {catalog}.silver.telemetry_clean
    GROUP BY regexp_replace(vehicle_id, '^VEH-', 'V')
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
print("Refreshed cc_dev.gold.dim_vehicle_sensor_trust with aligned vehicle IDs!")