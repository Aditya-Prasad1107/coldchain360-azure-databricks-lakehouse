# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Event Hubs Stream
# MAGIC Parses Event Hubs payloads and appends them to the bronze telemetry table.

dbutils.widgets.text("checkpoint_path", "/Volumes/main/coldchain360/checkpoints/eventhub")
checkpoint_path = dbutils.widgets.get("checkpoint_path")

connection_string = dbutils.secrets.get("coldchain360", "eventhub_connection_string")
eventhub_config = {
    "eventhubs.connectionString": connection_string,
    "eventhubs.consumerGroup": "$Default",
}

spark.sql("CREATE SCHEMA IF NOT EXISTS main.coldchain360_bronze")

raw = spark.readStream.format("eventhubs").options(**eventhub_config).load()

telemetry = (
    raw.selectExpr("CAST(body AS STRING) AS json_body", "enqueuedTime")
    .select("enqueuedTime", "json_body")
)

(
    telemetry.writeStream
    .format("delta")
    .option("checkpointLocation", checkpoint_path)
    .toTable("main.coldchain360_bronze.eventhub_telemetry")
)
