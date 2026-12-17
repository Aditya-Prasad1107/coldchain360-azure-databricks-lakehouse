from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE_CATALOG = spark.conf.get("bundle.catalog", "cc_dev")
BRONZE_SCHEMA = "bronze"

# ==============================================================================
# 1. TELEMETRY CLEAN (IoT Stream -> °C Standardization + Watermark Deduplication)
# ==============================================================================
telemetry_expectations = {
    "valid_event_id": "event_id IS NOT NULL",
    "valid_vehicle_id": "vehicle_id IS NOT NULL",
    "valid_event_ts": "event_ts IS NOT NULL",
}

@dp.table(
    name="telemetry_clean",
    comment="Cleansed, deduplicated reefer telemetry standardized to Celsius",
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_drop(telemetry_expectations)
@dp.expect("realistic_temp_c", "temperature_c BETWEEN -40.0 AND 60.0")
def telemetry_clean():
    df = spark.readStream.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.telemetry_raw")

    return (
        df.withColumn("event_ts", F.to_timestamp("event_ts"))
        .withColumn(
            "temperature_c",
            F.when(
                F.upper(F.trim(F.col("temp_unit"))) == "F",
                F.round((F.col("temperature") - 32.0) * 5.0 / 9.0, 2),
            ).otherwise(F.round(F.col("temperature"), 2)),
        )
        .withWatermark("event_ts", "10 minutes")
        .dropDuplicates(["event_id"])
        .select(
            "event_id",
            "vehicle_id",
            "sensor_id",
            "event_ts",
            "temperature_c",
            "humidity_pct",
            "door_open",
            "compressor_status",
            "lat",
            "lon",
            "battery_v",
            "_enqueued_at",
            "_ingested_at",
        )
    )

# ==============================================================================
# 2. CARRIER EVENTS CLEAN (Struct Flattening + Corrupted Row Filtering + Dedup)
# ==============================================================================
carrier_events_expectations = {
    "valid_event_id": "event_id IS NOT NULL",
    "valid_shipment_id": "shipment_id IS NOT NULL",
    "valid_event_type": "event_type IS NOT NULL AND trim(event_type) != ''",
}

@dp.table(
    name="carrier_events_clean",
    comment="Flattened and deduplicated carrier milestone & POD events",
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_drop(carrier_events_expectations)
@dp.expect("valid_event_ts", "event_ts IS NOT NULL")
def carrier_events_clean():
    df = spark.readStream.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.carrier_events_raw")

    return (
        df.select(
            F.col("event_id"),
            F.col("shipment_ref").alias("shipment_id"),
            F.col("batch_id"),
            F.to_timestamp("exported_at").alias("exported_at"),
            F.col("carrier.name").alias("carrier_name"),
            F.col("carrier.vehicle").alias("vehicle_id"),
            F.upper(F.trim(F.col("event.type"))).alias("event_type"),
            F.to_timestamp("event.ts").alias("event_ts"),
            F.col("event.location.lat").alias("event_lat"),
            F.col("event.location.lon").alias("event_lon"),
            F.col("proof_of_delivery.condition").alias("pod_condition"),
            F.col("proof_of_delivery.received_by").alias("pod_received_by"),
            F.col("proof_of_delivery.signature_url").alias("pod_signature_url"),
            F.col("proof_of_delivery.units_received").alias("pod_units_received"),
            F.col("_source_file"),
            F.col("_ingested_at"),
        )
        .dropDuplicates(["event_id"])
    )

# ==============================================================================
# 3. WEATHER CLEAN (Standardize Min/Max Temp to °C + Deduplicate City/Date)
# ==============================================================================
weather_expectations = {
    "valid_date": "weather_date IS NOT NULL",
    "valid_city": "city IS NOT NULL AND trim(city) != ''",
}

@dp.table(
    name="weather_clean",
    comment="Daily city weather standardized to Celsius",
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_drop(weather_expectations)
@dp.expect("realistic_max_temp_c", "max_temp_c BETWEEN -20.0 AND 55.0")
def weather_clean():
    df = spark.readStream.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.weather_raw")

    return (
        df.withColumn("weather_date", F.to_date("date"))
        .withColumn("city", F.initcap(F.trim(F.col("city"))))
        .withColumn(
            "max_temp_c",
            F.when(
                F.upper(F.trim(F.col("temp_unit"))) == "F",
                F.round((F.col("max_temp") - 32.0) * 5.0 / 9.0, 2),
            ).otherwise(F.round(F.col("max_temp"), 2)),
        )
        .withColumn(
            "min_temp_c",
            F.when(
                F.upper(F.trim(F.col("temp_unit"))) == "F",
                F.round((F.col("min_temp") - 32.0) * 5.0 / 9.0, 2),
            ).otherwise(F.round(F.col("min_temp"), 2)),
        )
        .withColumn(
            "is_heatwave",
            F.when(F.upper(F.trim(F.col("heatwave_flag"))).isin("Y", "YES", "TRUE", "1"), True).otherwise(False),
        )
        .dropDuplicates(["weather_date", "city"])
        .select(
            "weather_date",
            "city",
            "max_temp_c",
            "min_temp_c",
            "humidity_pct",
            "is_heatwave",
            "_source_file",
            "_ingested_at",
        )
    )
