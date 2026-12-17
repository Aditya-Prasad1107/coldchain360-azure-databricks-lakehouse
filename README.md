# ColdChain360: How We Stopped ₹1.97 Crore of Life-Saving Medicine From Spoiling in Transit

![ColdChain360 Executive Dashboard](assets/04_executive_aibi_dashboard.png)

---

## The Story: Why 15 Minutes of Heat Costs Millions

Imagine shipping a batch of cancer medication (*Trastuzumab*) or insulin across India in the middle of a summer heatwave. That medicine must stay strictly between **2°C and 8°C**. 

If a refrigerated truck’s compressor fails—or a driver leaves the cargo door open for 20 minutes at a highway stop—the medicine silently spoils. Worse yet:
* **The truck's GPS logs** sit in one system.
* **The shipment orders and medicine prices** sit in an ERP database.
* **The delivery scans and weather reports** arrive hours later as raw files.

By the time anyone realizes a shipment overheated, the medicine has already been delivered to a hospital—and finance teams can't even calculate the true rupee loss because medicine prices changed mid-month.

**I built ColdChain360 on Azure and Databricks to connect these scattered signals in real time, catch temperature breaches as continuous incidents, and give operations teams a single command center.**

---

## What the Data Revealed (700 Shipments Analyzed)

Once all data sources were unified into our Gold Star Schema, the platform uncovered four immediate truths:

1. **₹197.12 Lakhs (`₹1.97 Cr`) in Spoilage Losses:** Out of **700 shipments**, **98.7%** stayed safe—but just **9 breached shipments** caused nearly ₹2 Crore in losses, concentrated heavily in high-value biologics (*Trastuzumab* at ~₹118L and *Adalimumab* at ~₹66L).
2. **Why Trucks Overheated:** **45.5%** of temperature breaches were gradual thermal drift, **36.4%** were sudden compressor mechanical faults, and **18.2%** happened because a driver left the rear door open.
3. **One Carrier Drove 98% of the Loss:** **PolarPath Express** accounted for **₹193.42 Lakhs** of total spoilage alongside an average arrival delay of ~88 minutes.
4. **A Faulty Sensor Caught Before Failure:** By scoring sensor calibration age and battery health (`trust_score`), the system flagged vehicle **`V021`** (`trust_score = 60`, **428 days overdue for calibration**) before its readings could mislead dispatchers.

---

## How the Platform Works (From Raw Pings to Decisions)

```mermaid
flowchart LR
    subgraph Sources["1. Disconnected Sources (Azure)"]
        SQL[(Azure SQL DB<br/>Orders, Medicines,<br/>Trucks & Hubs)]
        ADLS[(ADLS Gen2 Storage<br/>Carrier JSON Scans &<br/>City Weather CSVs)]
        EH[[Azure Event Hubs<br/>Live Reefer Truck<br/>Temperature Pings]]
    end

    subgraph Bronze["2. Raw Vault (Bronze)"]
        B1[Watermark Loader<br/>Pulls only new/changed rows]
        B2[Auto Loader<br/>Handles evolving JSON schemas]
        B3[Kafka Stream<br/>Captures live IoT readings]
    end

    subgraph Silver["3. Clean & Trusted (Silver)"]
        S1[Lakeflow Declarative Pipeline<br/>Converts °F to °C, drops bad rows,<br/>removes duplicate pings]
        S2[History Tracking SCD Type 2<br/>Remembers old medicine prices &<br/>truck sensor swaps]
    end

    subgraph Gold["4. Business Answers (Gold)"]
        G1[Gaps-and-Islands Engine<br/>Groups bad pings into real incidents]
        G2[Executive Dashboard &<br/>Automated Email Alerts]
    end

    SQL --> B1 --> S2
    ADLS --> B2 --> S1
    EH --> B3 --> S1
    S1 --> G1
    S2 --> G1
    G1 --> G2
```

---

## Three Tough Problems Solved Under the Hood

### 1. Turning Millions of Sensor Pings into Real Incidents ("Gaps-and-Islands")
A truck sends a temperature reading every 5 minutes. If a truck overheats from `10:05–10:10`, cools back down at `10:15`, and overheats *again* from `10:20–10:30`, a basic `GROUP BY` lumps those together into one false 25-minute disaster.
* **The Fix:** Using SQL window functions (`LAG` + running `SUM`), the pipeline spots the exact moment temperature crosses out of bounds (`0 → 1`), groups consecutive bad readings into separate **incident islands**, and checks whether each individual streak lasted longer than that specific medicine's safety limit.

### 2. Valuing Spoiled Cargo at the Exact Price on the Day It Spoiled
In our Day-2 simulation, medicine costs increased in the ERP database. If an excursion happened *before* the price hike, valuing it at today's price would overstate financial losses.
* **The Fix:** Using **Lakeflow `AUTO CDC` (SCD Type 2)**, the Silver layer keeps a timeline (`__START_AT` and `__END_AT`) of every price change and sensor replacement. When calculating spoilage, the Gold layer matches each excursion timestamp to the exact product version valid at that moment.

### 3. Handling Real-World Messy Data Without Breaking the Pipeline
* **Evolving Carrier Files:** Halfway through the month, carrier delivery files added a brand-new `signature_url` field inside a nested JSON object, while other files contained blank/corrupted rows and duplicate scans. **Auto Loader** absorbed the new column automatically, while **Lakeflow Expectations** dropped corrupted rows (`1,852` raw scans → `1,800` clean) and deduplicated duplicate truck pings (`50` → `47`).
* **Zero Passwords in Code:** All database and Event Hub credentials live inside **Azure Key Vault**, linked securely to Databricks via Secret Scopes and Unity Catalog Managed Identities.

![Silver Lakeflow Declarative Pipeline](assets/02_silver_lakeflow_dag.png)

---

## Automated End-to-End Execution

Everything runs as a single orchestrated **Databricks Workflow** (`job_coldchain360_e2e`) in **5 minutes 12 seconds**:
1. **Parallel Ingestion:** Pulls SQL updates, new carrier/weather files, and live Event Hub telemetry at the same time.
2. **Silver Cleansing & History:** Runs the Lakeflow declarative pipeline once all three sources land.
3. **Gold Star Schema:** Rebuilds the 5 dimensions and 3 fact tables (`fact_excursion`, `fact_shipment_sla`, `fact_telemetry_5min`).
4. **Proactive Alerting:** Automatically checks `fact_excursion` and emails operations the moment a new spoilage breach is detected.

![End-to-End Workflow Orchestration](assets/03_e2e_workflow_job.png)

---

## Project Map

```text
coldchain360-azure-databricks-lakehouse/
├── README.md                                  # You are here
├── assets/                                    # Architecture, DAG & Dashboard screenshots
├── sql_setup/                                 # Azure SQL schema, seed data & Day-2 updates
│   ├── 01_ddl_source_tables.sql
│   ├── 02_seed_initial_data.sql
│   └── 03_incremental_day2.sql
├── notebooks/                                 # Ingestion & Gold Star Schema transformations
│   ├── 01_bronze_sql_ingestion.py             # Watermark-based incremental SQL loader
│   ├── 02_bronze_autoloader.py                # Auto Loader for nested JSON & CSV
│   ├── 03a_eventhub_producer.py               # Simulated reefer truck IoT generator
│   ├── 03b_bronze_eventhub_stream.py          # Event Hubs Kafka consumer
│   ├── 04_gold_dimensions.py                  # 5 Dimensions including Sensor Trust Score
│   ├── 05_gold_fact_excursion.py              # Gaps-and-Islands & Point-in-Time valuation
│   └── 06_gold_facts_sla_telemetry.py         # Shipment SLA & 5-minute sensor rollups
├── pipelines/pl_coldchain360_silver/          # Lakeflow Spark Declarative Pipeline
│   ├── silver_pipeline.py                     # Streaming cleansers & quality expectations
│   └── silver_cdc_dimensions.py               # AUTO CDC SCD Type 1 & Type 2 tables
└── analytics/                                 # Executive SQL queries & alert rules
    ├── 07_gold_business_query_book.sql
    └── sql_alerts.sql
```

---

## Tech Stack
* **Cloud & Security:** Azure Data Lake Storage Gen2, Azure SQL Database, Azure Event Hubs (Kafka protocol), Azure Key Vault, Unity Catalog
* **Compute & Pipelines:** Databricks Serverless Compute, Lakeflow Spark Declarative Pipelines (`pyspark.pipelines`), Structured Streaming, Auto Loader (`cloudFiles`)
* **Analytics & Orchestration:** Delta Lake, Databricks Workflows, Databricks SQL Alerts, Databricks AI/BI Dashboards
