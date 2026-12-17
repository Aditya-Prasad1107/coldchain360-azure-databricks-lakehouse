# Databricks notebook source
# MAGIC %md
# MAGIC # Azure Event Hubs Producer
# MAGIC Sends sample cold-chain telemetry records to an Event Hubs compatible endpoint.

from pyspark.sql import functions as F

dbutils.widgets.text("eventhub_name", "coldchain-telemetry")
eventhub_name = dbutils.widgets.get("eventhub_name")
connection_string = dbutils.secrets.get("coldchain360", "eventhub_connection_string")

payload = spark.table("main.coldchain360_source.telemetry").select(
    F.to_json(F.struct("*")).alias("body")
)

(
    payload.write
    .format("eventhubs")
    .options(
        **{
            "eventhubs.connectionString": connection_string,
            "eventhubs.eventHubName": eventhub_name,
        }
    )
    .save()
)
