# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

# 1. Configuration & Key Vault Secrets
dbutils.widgets.text("catalog", "cc_dev", "Target Unity Catalog")
catalog = dbutils.widgets.get("catalog")
jdbc_hostname = "sqldb-coldchain360-server.database.windows.net"
jdbc_port = 1433
jdbc_database = "sqldb-coldchain360"

jdbc_user = dbutils.secrets.get(scope="kv-coldchain", key="sql-user")
jdbc_password = dbutils.secrets.get(scope="kv-coldchain", key="sql-password")

jdbc_url = (
    f"jdbc:sqlserver://{jdbc_hostname}:{jdbc_port};"
    f"database={jdbc_database};"
    "encrypt=true;trustServerCertificate=true;loginTimeout=60;"
)

# COMMAND ----------

# 2. Ensuring Watermark Control Table Exists
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.etl_control.watermarks (
    table_name STRING,
    last_watermark TIMESTAMP,
    updated_on TIMESTAMP
) USING DELTA
""")

# COMMAND ----------

# 3. Incrementally Ingest Each Azure SQL Table
def ingest_table():
    tables = ["products", "facilities", "vehicles", "shipments"]

    for tbl in tables:
        wm_rows = spark.sql(
            f"SELECT last_watermark FROM {catalog}.etl_control.watermarks WHERE table_name = '{tbl}'"
        ).collect()
        last_wm = wm_rows[0][0] if wm_rows else "1900-01-01 00:00:00"

        print(f"Checking cc.{tbl} for rows with updated_at > '{last_wm}'...")

        pushdown_query = f"(SELECT * FROM cc.{tbl} WHERE updated_at > '{last_wm}') AS src"

        df = (
            spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", pushdown_query)
            .option("user", f'{jdbc_user}@sqldb-coldchain360-server')
            .option("password", jdbc_password)
            .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
            .load()
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_table", F.lit(f"cc.{tbl}"))
        )


        row_count = df.count()
        if row_count > 0:
            # Append raw rows into Bronze
            df.write.format("delta").mode("append").saveAsTable(f"{catalog}.bronze.{tbl}_raw")

            # Advance watermark to max(updated_at)
            new_wm = df.agg(F.max("updated_at")).collect()[0][0]
            spark.sql(f"""
                MERGE INTO {catalog}.etl_control.watermarks AS target
                USING (
                    SELECT '{tbl}' AS table_name,
                        TIMESTAMP '{new_wm}' AS last_watermark,
                        current_timestamp() AS updated_on
                ) AS source
                ON target.table_name = source.table_name
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)
            print(f"  -> Loaded {row_count} rows into {catalog}.bronze.{tbl}_raw (New watermark: {new_wm})")
        else:
            print(f"  -> No new rows for {tbl}.")

# COMMAND ----------

ingest_table()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM cc_dev.etl_control.watermarks ORDER BY table_name;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'products_raw' AS tbl, COUNT(*) AS cnt FROM cc_dev.bronze.products_raw
# MAGIC UNION ALL SELECT 'facilities_raw', COUNT(*) FROM cc_dev.bronze.facilities_raw
# MAGIC UNION ALL SELECT 'vehicles_raw', COUNT(*) FROM cc_dev.bronze.vehicles_raw
# MAGIC UNION ALL SELECT 'shipments_raw', COUNT(*) FROM cc_dev.bronze.shipments_raw;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM cc_dev.etl_control.watermarks ORDER BY table_name;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'products_raw' AS tbl, COUNT(*) AS cnt FROM cc_dev.bronze.products_raw
# MAGIC UNION ALL SELECT 'facilities_raw', COUNT(*) FROM cc_dev.bronze.facilities_raw
# MAGIC UNION ALL SELECT 'vehicles_raw', COUNT(*) FROM cc_dev.bronze.vehicles_raw
# MAGIC UNION ALL SELECT 'shipments_raw', COUNT(*) FROM cc_dev.bronze.shipments_raw;
# MAGIC