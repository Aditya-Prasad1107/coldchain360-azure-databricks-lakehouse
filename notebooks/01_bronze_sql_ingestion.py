# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze SQL Ingestion
# MAGIC Incrementally copies transactional source rows into the bronze Delta tables.

from pyspark.sql import functions as F

source_table = "main.coldchain360_source.telemetry"
bronze_table = "main.coldchain360_bronze.telemetry"

spark.sql("CREATE SCHEMA IF NOT EXISTS main.coldchain360_bronze")

source = spark.table(source_table)
(
    source
    .withColumn("_ingest_ts", F.current_timestamp())
    .write
    .format("delta")
    .mode("append")
    .saveAsTable(bronze_table)
)
