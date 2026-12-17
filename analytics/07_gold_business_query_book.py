# Databricks notebook source
# MAGIC %md
# MAGIC Executive KPI Summary

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_shipments,
# MAGIC     ROUND(SUM(shipment_value_inr) / 10000000.0, 2) AS total_cargo_value_cr,
# MAGIC     COUNT(actual_delivery_ts) AS delivered_shipments,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END) / NULLIF(COUNT(actual_delivery_ts), 0), 1) AS on_time_delivery_pct,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN is_cold_chain_compliant THEN 1 ELSE 0 END) / COUNT(*), 1) AS cold_chain_compliance_pct,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN is_sla_met THEN 1 ELSE 0 END) / NULLIF(COUNT(actual_delivery_ts), 0), 1) AS overall_sla_pct,
# MAGIC     ROUND(SUM(spoiled_value_inr), 2) AS total_spoiled_inr
# MAGIC FROM cc_dev.gold.fact_shipment_sla;

# COMMAND ----------

# MAGIC %md
# MAGIC Financial Spoilage by Product & Category

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.category,
# MAGIC     p.product_name,
# MAGIC     p.sku,
# MAGIC     CONCAT(p.min_temp_c, '°C to ', p.max_temp_c, '°C') AS safe_temp_range,
# MAGIC     COUNT(e.excursion_id) AS total_excursions,
# MAGIC     SUM(CASE WHEN e.is_spoilage_breach THEN 1 ELSE 0 END) AS spoilage_breaches,
# MAGIC     ROUND(MAX(e.peak_temp_c), 2) AS worst_peak_temp_c,
# MAGIC     ROUND(COALESCE(SUM(e.spoiled_value_inr), 0), 2) AS total_spoiled_inr
# MAGIC FROM cc_dev.gold.dim_product p
# MAGIC LEFT JOIN cc_dev.gold.fact_excursion e
# MAGIC     ON p.sku = e.sku
# MAGIC GROUP BY p.category, p.product_name, p.sku, p.min_temp_c, p.max_temp_c
# MAGIC ORDER BY total_spoiled_inr DESC, total_excursions DESC;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Carrier Partner SLA Scorecard

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COALESCE(carrier_name, 'Unassigned') AS carrier_name,
# MAGIC     COUNT(*) AS total_shipments,
# MAGIC     COUNT(actual_delivery_ts) AS delivered_count,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN is_on_time THEN 1 ELSE 0 END) / NULLIF(COUNT(actual_delivery_ts), 0), 1) AS otd_pct,
# MAGIC     ROUND(AVG(arrival_delay_min), 1) AS avg_delay_min,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN is_cold_chain_compliant THEN 1 ELSE 0 END) / COUNT(*), 1) AS compliance_pct,
# MAGIC     ROUND(SUM(spoiled_value_inr), 2) AS spoiled_value_inr
# MAGIC FROM cc_dev.gold.fact_shipment_sla
# MAGIC GROUP BY COALESCE(carrier_name, 'Unassigned')
# MAGIC ORDER BY spoiled_value_inr DESC, otd_pct ASC;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Root-Cause Analysis (Door Open vs. Compressor Fault)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN had_compressor_fault AND had_door_open THEN 'Compressor Fault + Door Open'
# MAGIC         WHEN had_compressor_fault THEN 'Compressor Mechanical Fault'
# MAGIC         WHEN had_door_open THEN 'Driver Door Left Open'
# MAGIC         ELSE 'Ambient / Gradual Drift'
# MAGIC     END AS root_cause,
# MAGIC     COUNT(*) AS excursion_incidents,
# MAGIC     SUM(CASE WHEN is_spoilage_breach THEN 1 ELSE 0 END) AS spoilage_breaches,
# MAGIC     ROUND(AVG(duration_min), 1) AS avg_duration_min,
# MAGIC     ROUND(AVG(peak_temp_c), 2) AS avg_peak_temp_c,
# MAGIC     ROUND(SUM(spoiled_value_inr), 2) AS total_spoiled_inr
# MAGIC FROM cc_dev.gold.fact_excursion
# MAGIC GROUP BY 1
# MAGIC ORDER BY total_spoiled_inr DESC;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC High-Risk Trade Lanes (Origin → Destination Corridors)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     CONCAT(origin_city, ' -> ', dest_city) AS trade_lane,
# MAGIC     COUNT(*) AS shipments,
# MAGIC     SUM(excursion_count) AS total_excursions,
# MAGIC     SUM(spoilage_breach_count) AS spoilage_breaches,
# MAGIC     ROUND(AVG(arrival_delay_min), 1) AS avg_delay_min,
# MAGIC     ROUND(SUM(spoiled_value_inr), 2) AS spoiled_value_inr
# MAGIC FROM cc_dev.gold.fact_shipment_sla
# MAGIC GROUP BY origin_city, dest_city
# MAGIC HAVING SUM(excursion_count) > 0 OR COUNT(*) >= 10
# MAGIC ORDER BY spoiled_value_inr DESC, total_excursions DESC
# MAGIC LIMIT 15;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC External Weather & Heatwave Impact on Cold-Chain Compliance

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     dest_had_heatwave AS is_heatwave_day,
# MAGIC     COUNT(*) AS shipments,
# MAGIC     ROUND(AVG(dest_weather_max_temp_c), 1) AS avg_ambient_max_c,
# MAGIC     ROUND(100.0 * SUM(CASE WHEN is_cold_chain_compliant THEN 1 ELSE 0 END) / COUNT(*), 1) AS compliance_pct,
# MAGIC     ROUND(AVG(arrival_delay_min), 1) AS avg_delay_min,
# MAGIC     ROUND(SUM(spoiled_value_inr), 2) AS spoiled_value_inr
# MAGIC FROM cc_dev.gold.fact_shipment_sla
# MAGIC WHERE dest_weather_max_temp_c IS NOT NULL
# MAGIC GROUP BY dest_had_heatwave
# MAGIC ORDER BY dest_had_heatwave DESC;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Fleet Sensor Trust & Maintenance Priority Queue

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     st.vehicle_id,
# MAGIC     st.sensor_id,
# MAGIC     st.reefer_model,
# MAGIC     st.carrier_name,
# MAGIC     st.last_calibration_date,
# MAGIC     st.days_since_calibration,
# MAGIC     st.trust_score,
# MAGIC     st.trust_tier,
# MAGIC     st.total_readings,
# MAGIC     st.low_battery_readings,
# MAGIC     COUNT(e.excursion_id) AS linked_excursions
# MAGIC FROM cc_dev.gold.dim_vehicle_sensor_trust st
# MAGIC LEFT JOIN cc_dev.gold.fact_excursion e
# MAGIC     ON st.vehicle_id = e.vehicle_id
# MAGIC GROUP BY
# MAGIC     st.vehicle_id, st.sensor_id, st.reefer_model, st.carrier_name,
# MAGIC     st.last_calibration_date, st.days_since_calibration, st.trust_score,
# MAGIC     st.trust_tier, st.total_readings, st.low_battery_readings
# MAGIC ORDER BY st.trust_score ASC, linked_excursions DESC
# MAGIC LIMIT 15;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Proof-of-Delivery (POD) Signature Audit (Schema Evolution Validation)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     DATE(actual_delivery_ts) AS delivery_date,
# MAGIC     COUNT(*) AS delivered_shipments,
# MAGIC     SUM(CASE WHEN pod_signature_url IS NOT NULL THEN 1 ELSE 0 END) AS with_digital_signature,
# MAGIC     SUM(CASE WHEN pod_signature_url IS NULL THEN 1 ELSE 0 END) AS missing_signature,
# MAGIC     SUM(CASE WHEN pod_condition != 'GOOD' AND pod_condition IS NOT NULL THEN 1 ELSE 0 END) AS damaged_pod_reports
# MAGIC FROM cc_dev.gold.fact_shipment_sla
# MAGIC WHERE actual_delivery_ts IS NOT NULL
# MAGIC GROUP BY DATE(actual_delivery_ts)
# MAGIC ORDER BY delivery_date;
# MAGIC