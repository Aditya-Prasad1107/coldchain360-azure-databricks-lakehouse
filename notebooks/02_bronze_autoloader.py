# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Autoloader
# MAGIC Streams files from a cloud volume into a bronze Delta table.

dbutils.widgets.text("source_path", "/Volumes/main/coldchain360/raw/incoming")
dbutils.widgets.text("checkpoint_path", "/Volumes/main/coldchain360/checkpoints/telemetry")

from pyspark.sql import functions as F

source_path = dbutils.widgets.get("source_path")
checkpoint_path = dbutils.widgets.get("checkpoint_path")

spark.sql("CREATE SCHEMA IF NOT EXISTS main.coldchain360_bronze")

stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.inferColumnTypes", "true")
    .load(source_path)
    .withColumn("_ingest_ts", F.current_timestamp())
)

(
    stream.writeStream
    .format("delta")
    .option("checkpointLocation", checkpoint_path)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable("main.coldchain360_bronze.autoloader_telemetry")
)
