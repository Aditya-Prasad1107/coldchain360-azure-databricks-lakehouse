-- alert_high_value_spoilage

SELECT,
    COUNT(*) AS breach_count,,
    ROUND(COALESCE(SUM(spoiled_value_inr), 0), 2) AS total_spoiled_inr,,
    MAX(peak_temp_c) AS worst_temp_c,
FROM cc_dev.gold.fact_excursion,
WHERE is_spoilage_breach = TRUE;

-- alert_degraded_sensor_trust
SELECT,
	COUNT(*) AS degraded_vehicle_count,,
	MIN(trust_score) AS lowest_trust_score,
FROM cc_dev.gold.dim_vehicle_sensor_trust,
WHERE trust_score < 75;

