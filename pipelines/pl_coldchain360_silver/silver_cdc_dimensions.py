import dlt
from pyspark.sql import functions as F

dlt.create_streaming_table(
    name="dim_shipment",
    comment="Slowly changing shipment dimension",
)

dlt.apply_changes(
    target="dim_shipment",
    source="main.coldchain360_source.shipment",
    keys=["shipment_id"],
    sequence_by=F.col("updated_ts"),
    stored_as_scd_type=2,
)

dlt.create_streaming_table(
    name="dim_package",
    comment="Slowly changing package dimension",
)

dlt.apply_changes(
    target="dim_package",
    source="main.coldchain360_source.package",
    keys=["package_id"],
    sequence_by=F.col("updated_ts"),
    stored_as_scd_type=2,
)
