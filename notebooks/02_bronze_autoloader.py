# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

dbutils.widgets.text("catalog", "cc_dev", "Target Unity Catalog")
catalog = dbutils.widgets.get("catalog")
storage_acct = "stcoldchain360dev"

# COMMAND ----------

# Carrier Events JSON (Multi-line JSON with nested 'records' array + schema evolution)

def get_carrier_events():
    carrier_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiline", "true")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaLocation", f"abfss://checkpoints@{storage_acct}.dfs.core.windows.net/autoloader/carrier_events_schema")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .load(f"abfss://landing@{storage_acct}.dfs.core.windows.net/carrier_events/")
    .select(
        F.col("batch_id"),
        F.col("exported_at"),
        F.explode("records").alias("record"),
        F.col("_metadata.file_path").alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    )
    .select("batch_id", "exported_at", "record.*", "_source_file", "_ingested_at")
    )

    (
        carrier_stream.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"abfss://checkpoints@{storage_acct}.dfs.core.windows.net/autoloader/carrier_events_ckpt")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(f"{catalog}.bronze.carrier_events_raw")
        .awaitTermination()
    )

    print("Carrier events loaded successfully!")

# COMMAND ----------

# 2. Weather CSV

def get_weather_events():
    # 2. Weather CSV
    weather_stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation", f"abfss://checkpoints@{storage_acct}.dfs.core.windows.net/autoloader/weather_schema")
        .load(f"abfss://landing@{storage_acct}.dfs.core.windows.net/weather/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

    (
        weather_stream.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"abfss://checkpoints@{storage_acct}.dfs.core.windows.net/autoloader/weather_ckpt")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(f"{catalog}.bronze.weather_raw")
        .awaitTermination()
    )

    print("Weather CSVs loaded successfully!")

# COMMAND ----------

get_carrier_events()

# COMMAND ----------

get_weather_events()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'carrier_events_raw' AS tbl, COUNT(*) AS cnt FROM cc_dev.bronze.carrier_events_raw
# MAGIC UNION ALL
# MAGIC SELECT 'weather_raw' AS tbl, COUNT(*) AS cnt FROM cc_dev.bronze.weather_raw;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify schema evolution (signature_url added automatically from Day 11 onward)
# MAGIC DESCRIBE TABLE cc_dev.bronze.carrier_events_raw;
# MAGIC