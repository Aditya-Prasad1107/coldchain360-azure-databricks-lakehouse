import dlt
from pyspark.sql import functions as F

@dlt.table(
    name="shipment",
    comment="Clean shipment records",
)
@dlt.expect_or_drop("valid_shipment_id", "shipment_id IS NOT NULL")
def shipment():
    return (
        spark.readStream.format("delta")
        .option("readChangeFeed", "true")
        .table("main.coldchain360_source.shipment")
        .filter("operation != 'delete'")
        .drop("_rescued_data")
        .drop("operation")
    )

@dlt.table(
    name="package",
    comment="Clean package records",
)
@dlt.expect_or_drop("valid_package_id", "package_id IS NOT NULL")
def package():
    return (
        spark.readStream.format("delta")
        .option("readChangeFeed", "true")
        .table("main.coldchain360_source.package")
        .filter("operation != 'delete'")
        .drop("operation")
    )

@dlt.table(
    name="location",
    comment="Clean location records",
)
def location():
    return (
        spark.readStream.format("delta")
        .option("readChangeFeed", "true")
        .table("main.coldchain360_source.location")
        .filter("operation != 'delete'")
        .drop("operation")
    )

@dlt.table(
    name="telemetry",
    comment="Validated telemetry readings",
)
@dlt.expect_or_drop("valid_temperature", "temperature_c IS NOT NULL")
@dlt.expect_or_drop("valid_event_time", "event_ts IS NOT NULL")
@dlt.expect("battery_in_range", "battery_pct BETWEEN 0 AND 100")
def telemetry():
    return (
        spark.readStream.table("main.coldchain360_bronze.telemetry")
        .withColumn("_silver_ingest_ts", F.current_timestamp())
    )
