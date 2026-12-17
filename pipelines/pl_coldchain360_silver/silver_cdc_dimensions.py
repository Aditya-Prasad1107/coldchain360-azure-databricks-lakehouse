from pyspark import pipelines as dp
from pyspark.sql import functions as F

BRONZE_CATALOG = "cc_dev"
BRONZE_SCHEMA = "bronze"

"""
Note that we could have used @dp.table for products_cdc_source, but we'll use @dp.view for products_cdc_source
If we used @dp.table for products_cdc_source, Lakeflow would materialize an extra physical Delta table in cc_dev.silver just to hold rows before AUTO CDC processes them—doubling storage and write latency.
@dp.view creates a virtual streaming view that exists only in memory during pipeline execution. It reads incrementally, filters out bad/null keys and streams those records straight into target with zero extra disk writes!
"""

# ==============================================================================
# 1. PRODUCTS SILVER (SCD Type 2 -> Tracks historical unit_cost_inr changes)
# ==============================================================================
@dp.view(name="products_cdc_source")
def products_cdc_source():
    return (
        spark.readStream.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.products_raw")
        .filter("sku IS NOT NULL AND unit_cost_inr >= 0")
    )

dp.create_streaming_table(
    name="products_silver",
    comment="SCD Type 2 product catalog tracking historical unit cost and temperature thresholds",
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    target="products_silver",
    source="products_cdc_source",
    keys=["sku"],
    sequence_by=F.col("updated_at"),
    except_column_list=["_ingested_at", "_source_table"],
    stored_as_scd_type=2,
)

# ==============================================================================
# 2. VEHICLES SILVER (SCD Type 2 -> Tracks sensor swaps & calibration history)
# ==============================================================================
@dp.view(name="vehicles_cdc_source")
def vehicles_cdc_source():
    return (
        spark.readStream.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.vehicles_raw")
        .filter("vehicle_id IS NOT NULL")
    )

dp.create_streaming_table(
    name="vehicles_silver",
    comment="SCD Type 2 fleet registry tracking sensor replacements and reefer status history",
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    target="vehicles_silver",
    source="vehicles_cdc_source",
    keys=["vehicle_id"],
    sequence_by=F.col("updated_at"),
    except_column_list=["_ingested_at", "_source_table"],
    stored_as_scd_type=2,
)

# ==============================================================================
# 3. FACILITIES SILVER (SCD Type 1 -> Latest facility master data)
# ==============================================================================
@dp.view(name="facilities_cdc_source")
def facilities_cdc_source():
    return (
        spark.readStream.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.facilities_raw")
        .filter("facility_id IS NOT NULL")
    )

dp.create_streaming_table(
    name="facilities_silver",
    comment="SCD Type 1 cold storage facilities and hubs",
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    target="facilities_silver",
    source="facilities_cdc_source",
    keys=["facility_id"],
    sequence_by=F.col("updated_at"),
    except_column_list=["_ingested_at", "_source_table"],
    stored_as_scd_type=1,
)

# ==============================================================================
# 4. SHIPMENTS SILVER (SCD Type 1 -> Latest shipment status and schedule)
# ==============================================================================
@dp.view(name="shipments_cdc_source")
def shipments_cdc_source():
    return (
        spark.readStream.table(f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.shipments_raw")
        .filter("shipment_id IS NOT NULL AND sku IS NOT NULL")
    )

dp.create_streaming_table(
    name="shipments_silver",
    comment="SCD Type 1 shipment orders and live lifecycle status",
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    target="shipments_silver",
    source="shipments_cdc_source",
    keys=["shipment_id"],
    sequence_by=F.col("updated_at"),
    except_column_list=["_ingested_at", "_source_table"],
    stored_as_scd_type=1,
)
