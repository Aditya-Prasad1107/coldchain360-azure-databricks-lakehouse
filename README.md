# coldchain360-databricks-lakehouse

An end-to-end Azure and Databricks medallion lakehouse for pharmaceutical cold-chain IoT telemetry.

## Architecture

- **Bronze**: SQL source ingestion, cloud-file autoloading, and Azure Event Hubs streaming.
- **Silver**: Lakeflow pipelines with CDC dimensional history and validated telemetry.
- **Gold**: shipment and package dimensions, excursion facts, and SLA telemetry facts.
- **Analytics**: reusable business queries, alert rules, and an executive dashboard source.
- **Operations**: Databricks Asset Bundles for repeatable pipeline and job deployment.

## Repository layout

```text
sql_setup/       Unity Catalog and source table setup
notebooks/       Bronze ingestion and Gold transformation notebooks
pipelines/       Lakeflow declarative pipeline code
analytics/       Business queries and alert SQL
bundles/         Databricks Asset Bundle configuration
assets/          Architecture and dashboard images
```

## Quick start

1. Run `sql_setup/01_ddl_source_tables.sql` to create the Unity Catalog source tables.
2. Run `sql_setup/02_seed_initial_data.sql` to load the initial shipment dataset.
3. Deploy the bundle:

   ```bash
   databricks bundle validate -t dev
   databricks bundle deploy -t dev
   databricks bundle run coldchain360_job -t dev
   ```

4. Run `sql_setup/03_incremental_day2.sql` to demonstrate the incremental CDC load.

## Architecture visuals

### Unity Catalog lineage

![Unity Catalog lineage](assets/01_unity_catalog_lineage.png)

### Silver Lakeflow DAG

![Silver Lakeflow DAG](assets/02_silver_lakeflow_dag.png)

### End-to-end workflow job

![End-to-end workflow job](assets/03_e2e_workflow_job.png)

### Executive AI/BI dashboard

![Executive AI/BI dashboard](assets/04_executive_aibi_dashboard.png)
