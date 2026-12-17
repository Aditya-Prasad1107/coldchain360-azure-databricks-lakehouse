# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType

# COMMAND ----------

dbutils.widgets.text("catalog", "cc_dev", "Target Unity Catalog")
catalog = dbutils.widgets.get("catalog")
storage_acct = "stcoldchain360dev"
eh_namespace = "ehns-coldchain360"

# COMMAND ----------

# 1. Fetching Listen Credentials from Key Vault
eh_conn_str = dbutils.secrets.get(scope="kv-coldchain", key="eh-conn-str")
eh_name = dbutils.secrets.get(scope="kv-coldchain", key="eh-name")

clean_eh_conn_str = ";".join(
    part for part in eh_conn_str.split(";") if not part.startswith("EntityPath=")
)

bootstrap_servers = f"{eh_namespace}.servicebus.windows.net:9093"
sasl_jaas = (
    'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
    f'username="$ConnectionString" password="{clean_eh_conn_str}";'
)


# COMMAND ----------

# 2. Raw Telemetry Schema
telemetry_schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("vehicle_id", StringType(), True),
    StructField("sensor_id", StringType(), True),
    StructField("event_ts", StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("temp_unit", StringType(), True),
    StructField("humidity_pct", DoubleType(), True),
    StructField("door_open", BooleanType(), True),
    StructField("compressor_status", StringType(), True),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
    StructField("battery_v", DoubleType(), True),
])

# COMMAND ----------

# 3. Reading Stream via Kafka Endpoint
def read_and_write_telemetry_stream():
    raw_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap_servers)
    .option("subscribe", eh_name)
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", sasl_jaas)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
    )

    parsed_stream = (
        raw_stream.select(
            F.col("value").cast("string").alias("raw_json"),
            F.col("timestamp").alias("_enqueued_at"),
            F.col("partition").alias("_partition"),
            F.col("offset").alias("_offset"),
        )
        .withColumn("data", F.from_json(F.col("raw_json"), telemetry_schema))
        .select("data.*", "raw_json", "_enqueued_at", "_partition", "_offset")
        .withColumn("_ingested_at", F.current_timestamp())
    )

    # 4. Write Micro-Batch to Bronze & Stop Cleanly
    (
        parsed_stream.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"abfss://checkpoints@{storage_acct}.dfs.core.windows.net/eventhub/telemetry_ckpt")
        .trigger(availableNow=True)
        .toTable(f"{catalog}.bronze.telemetry_raw")
        .awaitTermination()
    )

    print("Telemetry stream ingested into cc_dev.bronze.telemetry_raw!")

# COMMAND ----------

read_and_write_telemetry_stream()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_rows FROM cc_dev.bronze.telemetry_raw;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM cc_dev.bronze.telemetry_raw LIMIT 10;
# MAGIC