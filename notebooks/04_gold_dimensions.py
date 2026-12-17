# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Dimensions
# MAGIC Builds package, shipment, and location dimensions from silver data.

spark.sql("CREATE SCHEMA IF NOT EXISTS main.coldchain360_gold")

def build_dimension(source_table, target_table, key_column):
    source = spark.table(source_table)
    (
        source
        .dropDuplicates([key_column])
        .write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

build_dimension("main.coldchain360_silver.package", "main.coldchain360_gold.dim_package", "package_id")
build_dimension("main.coldchain360_silver.shipment", "main.coldchain360_gold.dim_shipment", "shipment_id")
build_dimension("main.coldchain360_silver.location", "main.coldchain360_gold.dim_location", "location_id")
