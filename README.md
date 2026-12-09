# CareSync Health Network — Azure Data Platform (`caresync_adf`)

> [!IMPORTANT]
> **Why This Project Exists:** CareSync Health Network operates across multiple hospitals and external diagnostic/insurance partners. Without an automated, metadata-driven platform, combining internal patient/doctor records with daily partner lab results and insurance feeds is manual, fragile, and leaves clinical and operational reports outdated without anyone noticing.

This repository implements an end-to-end **Medallion Architecture** data platform orchestrated with **Azure Data Factory (ADF)** and processed on **Azure Databricks** (Unity Catalog + Delta Lake), using **Azure SQL Database** for control/audit metadata, **Azure Data Lake Storage Gen2 (ADLS)** for landing storage, **Azure Key Vault** for secret management, and **Azure Logic Apps** for automated run notifications.

For a deep-dive, file-by-file technical reference, see [summary.md](summary.md).

---

## Why CareSync Exists: Background, Problem & Solution Approach

### 1. Background — The Reality Across Hospitals & Partners
* **Internal hospital systems:** Each hospital maintains core operational data—`hospitals`, `doctors`, and `patients`—inside its own transactional PostgreSQL database.
* **External partner feeds:** Outside partners deliver daily `lab_results` and updated `insurance_providers` files separately as CSV drops in cloud storage.
* **Manual consolidation bottleneck:** Bringing these internal databases and external partner files together manually does not scale and introduces human error.

### 2. The Problem — What Breaks Today
> [!WARNING]
> Disconnected data sources and manual pipelines mean leadership and care teams cannot trust that their dashboards are complete, current, or accurate.

* **Siloed, unaligned data:** Patient demographics, lab results, and insurance coverage live in different systems and never line up automatically for a unified patient or hospital view.
* **High friction for growth:** New hospitals, doctors, and partner feeds keep getting added, yet there is no standardized, configuration-driven way to onboard a new source without rewriting pipeline code.
* **Silent failures & stale reporting:** When a feed is missed or a load fails, reports become outdated—and **nobody notices until the reports are already wrong**.

### 3. Solution Approach — How This Platform Solves It
> [!TIP]
> CareSync replaces ad-hoc manual effort with a **metadata-driven, self-auditing Medallion pipeline** that scales to new tables via configuration rows rather than new code.

| Business Pain Point | Engineering Solution | Where It Lives |
| --- | --- | --- |
| **No scalable way to onboard new sources** | Metadata-driven ADF framework reads `ctrl.table_config` and `ctrl.watermark` to dynamically run `FULL`, `APPEND`, and `MERGE` loads for PostgreSQL & CSV sources | [create_control_tables.sql](MetadataQueries/create_control_tables.sql), [PL_SOURCE_TO_SILVER_MAIN.json](AzureADF/pipeline/PL_SOURCE_TO_SILVER_MAIN.json) |
| **Siloed, unaligned raw files & tables** | Step-by-step **Medallion refinement** in Databricks (`Landing` → `Bronze` raw → `Silver` verified/deduplicated → `Gold` business-ready analytics) | [Landing_to_Bronze.ipynb](AzureDataBricks/Landing_to_Bronze.ipynb), [Bronze_to_Silver.ipynb](AzureDataBricks/Bronze_to_Silver.ipynb), [Gold/](AzureDataBricks/Gold/) |
| **Silent failures & outdated reports** | Automated per-table tracking in `ctrl.audit_log` plus instant status email alerts via Azure Logic Apps on completion or failure | [PL_MASTER.json](AzureADF/pipeline/PL_MASTER.json), [PL_SEND_EMAIL.json](AzureADF/pipeline/PL_SEND_EMAIL.json) |

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Sources["Data Sources"]
        PG["Neon PostgreSQL\n(hospitals, doctors, patients)"]
        CSV["ADLS Gen2 source container\n(insurance_providers.csv, lab_results_*.csv)"]
    end

    subgraph Control["Control & Security"]
        KV["Azure Key Vault"]
        SQL["Azure SQL Database\n(ctrl.table_config, ctrl.watermark, ctrl.audit_log)"]
    end

    subgraph Orchestration["Azure Data Factory"]
        MASTER["PL_MASTER"]
        S2S_M["PL_SOURCE_TO_SILVER_MAIN"]
        S2S_I["PL_SOURCE_TO_SILVER_INNER"]
        S2G["PL_SILVER_TO_GOLD"]
        MAIL["PL_SEND_EMAIL"]
    end

    subgraph Lakehouse["ADLS Gen2 & Databricks (adb_caresync)"]
        LAND["Landing Volume\n(/Volumes/adb_caresync/landing/landing_volume)"]
        BRONZE["Bronze Delta Tables\n(adb_caresync.bronze.*)"]
        SILVER["Silver Delta Tables\n(adb_caresync.silver.* + calendar)"]
        GOLD["Gold Analytics Tables\n(patient_360, hospital_daily_summary, lab_test_trends)"]
    end

    ALERT["Azure Logic Apps\n(Email Alert)"]

    PG -->|Copy Parquet| LAND
    CSV -->|Binary Copy CSV| LAND
    KV -.->|Secrets| Orchestration
    SQL <-->|Config / Watermarks / Audit| Orchestration

    MASTER --> S2S_M --> S2S_I
    S2S_I --> LAND
    LAND -->|Landing_to_Bronze.ipynb| BRONZE
    BRONZE -->|Bronze_to_Silver.ipynb| SILVER

    MASTER --> S2G
    SILVER -->|Gold/NB_*.py| GOLD

    MASTER --> MAIL --> ALERT
```

---

## Repository Structure

```text
caresync_adf/
├── README.md                                  # Project overview & setup guide
├── summary.md                                 # Detailed file-by-file technical summary
├── AzureADF/
│   ├── publish_config.json                    # ADF Git publish config (adf_publish)
│   ├── linkedService/                         # ADLS, Databricks, Azure SQL, Neon Postgres, Key Vault
│   ├── dataset/                               # AzureSqlTable1, DS_ADLS_Parquet1, DS_Csv_Binary, DS_PostgreSql
│   └── pipeline/                              # PL_MASTER, PL_SOURCE_TO_SILVER_*, PL_SILVER_TO_GOLD, PL_SEND_EMAIL, test
├── AzureDataBricks/
│   ├── Landing_to_Bronze.ipynb                # Ingests Landing Parquet/CSV into Bronze Delta tables
│   ├── Bronze_to_Silver.ipynb                 # Applies FULL / APPEND / MERGE loads into Silver Delta tables
│   ├── Prepare calendar table.ipynb           # Builds adb_caresync.silver.calendar (1940–2030)
│   └── Gold/
│       ├── NB_patient_360.py                  # Builds adb_caresync.gold.patient_360
│       ├── NB_hospital_daily_summary.py       # Builds adb_caresync.gold.hospital_daily_summary
│       └── NB_lab_test_trends.py              # Builds adb_caresync.gold.lab_test_trends
├── GoldSTTM/
│   └── sttm_silver_to_gold.xlsx               # Silver-to-Gold Source-to-Target Mapping (v1.0)
├── MetadataQueries/
│   ├── create_control_tables.sql              # DDL + seed rows for ctrl.table_config & ctrl.watermark
│   ├── drop_control_tables.sql                # FK-safe drop script for ctrl schema tables
│   └── insert_sample_audit_log.sql            # Sample ctrl.audit_log insert for testing
└── SourceData/
    ├── postgres/
    │   ├── create_source_tables.sql           # Neon Postgres DDL + initial synthetic seed data
    │   ├── run_incremental_load.sql           # Incremental load simulation (round 1)
    │   └── run_incremental_load_round_2.sql   # Incremental load simulation (round 2)
    └── adls_csv/
        ├── Initial_load/                      # insurance_providers.csv (25 rows), lab_results_*.csv (8,228 rows)
        └── Incremental_load/                  # insurance_providers.csv (30 rows), lab_results_*.csv (20 rows)
```

---

## Core Components

### 1. Data Sources
- **Internal Hospital System (`neon_postgres`)**: Hosted in Neon PostgreSQL (`public` schema), seeded by [create_source_tables.sql](SourceData/postgres/create_source_tables.sql):
  - `hospitals` (~50 rows, `FULL` load)
  - `doctors` (~500 rows, `FULL` load)
  - `patients` (~5,000 rows, `MERGE` load on `patient_id` with `updated_at` watermark)
- **External Partner Feeds (`adls_csv`)**: Stored in the ADLS `source` container:
  - `insurance_providers.csv` (`FULL` load; 25 initial rows, 30 incremental rows)
  - `lab_results_*.csv` (`APPEND` load; 8,228 initial rows, 20 incremental rows)

### 2. Metadata & Control Framework
Defined in [create_control_tables.sql](MetadataQueries/create_control_tables.sql) inside Azure SQL Database (`ctrl` schema):
- **`ctrl.table_config`**: Configures active tables across `SOURCE_TO_SILVER` and `SILVER_TO_GOLD`, including `load_type` (`FULL`, `APPEND`, `MERGE`), `watermark_column`, and `merge_keys`.
- **`ctrl.watermark`**: Stores the last processed watermark per incremental table (`patients`, `lab_results`), initialized to `1900-01-01T00:00:00`.
- **`ctrl.audit_log`**: Tracks per-table, per-stage execution status (`IN_PROGRESS`, `SUCCESS`, `FAILED`), `records_written`, and timestamps keyed by `adf_run_id`.

### 3. ADF Pipeline Hierarchy
- **`PL_MASTER`** ([PL_MASTER.json](AzureADF/pipeline/PL_MASTER.json)):
  1. Executes `PL_SOURCE_TO_SILVER_MAIN` in parallel for `neon_postgres` and `adls_csv`.
  2. Executes `PL_SILVER_TO_GOLD` after both source-to-silver branches complete.
  3. Executes `PL_SEND_EMAIL` to query `ctrl.audit_log` and POST a status payload to an Azure Logic App endpoint.
- **`PL_SOURCE_TO_SILVER_MAIN`** ([PL_SOURCE_TO_SILVER_MAIN.json](AzureADF/pipeline/PL_SOURCE_TO_SILVER_MAIN.json)): Reads active rows for the given `source_system`, logs `IN_PROGRESS` in `ctrl.audit_log`, and triggers `PL_SOURCE_TO_SILVER_INNER` in parallel (`isSequential: false`).
- **`PL_SOURCE_TO_SILVER_INNER`** ([PL_SOURCE_TO_SILVER_INNER.json](AzureADF/pipeline/PL_SOURCE_TO_SILVER_INNER.json)): Reads table metadata and watermark, copies source data to ADLS `landing`, runs `Landing_to_Bronze` and `Bronze_to_Silver` Databricks notebooks, updates `ctrl.audit_log` to `SUCCESS`, and updates `ctrl.watermark` for non-`FULL` loads.
- **`PL_SILVER_TO_GOLD`** ([PL_SILVER_TO_GOLD.json](AzureADF/pipeline/PL_SILVER_TO_GOLD.json)): Reads active `SILVER_TO_GOLD` rows and runs `/caresync-repo/caresync-adb-repo/Gold/NB_<gold_table_name>` in parallel, logging status and `records_written` to `ctrl.audit_log`.

### 4. Databricks Lakehouse (`adb_caresync`)
- **Landing → Bronze** ([Landing_to_Bronze.ipynb](AzureDataBricks/Landing_to_Bronze.ipynb)): Reads Parquet or CSV from `/Volumes/adb_caresync/landing/landing_volume/<source_system>/<table_name>/<landing_timestamp>/`, adds `landing_timestamp` and `insert_timestamp`, and appends to `adb_caresync.bronze.<table_name>`.
- **Bronze → Silver** ([Bronze_to_Silver.ipynb](AzureDataBricks/Bronze_to_Silver.ipynb)): Filters Bronze by `landing_timestamp`, adds `insert_timestamp` and `update_timestamp`, and writes to `adb_caresync.silver.<table_name>` using `overwrite` (`FULL`), `append` (`APPEND`), or Delta `MERGE INTO` (`MERGE`), returning the processed row count.
- **Silver Calendar Dimension** ([Prepare calendar table.ipynb](AzureDataBricks/Prepare%20calendar%20table.ipynb)): Generates `adb_caresync.silver.calendar` (`1940-01-01` through `2030-12-31`).
- **Silver → Gold** ([Gold/](AzureDataBricks/Gold/) & [sttm_silver_to_gold.xlsx](GoldSTTM/sttm_silver_to_gold.xlsx)): Full-rebuild (`CREATE OR REPLACE TABLE`) analytics tables:
  - `adb_caresync.gold.patient_360` — 1 row per patient with hospital, insurance, and lab test summary metrics.
  - `adb_caresync.gold.hospital_daily_summary` — 1 row per hospital per day with test rates and `LAG()` day-over-day volume change.
  - `adb_caresync.gold.lab_test_trends` — 1 row per test type per month with abnormal/critical rates and `LAG()` month-over-month rate change.

---

## Setup & Execution

1. **Provision Secrets in Azure Key Vault**:
   - `adb-token`: Azure Databricks Personal Access Token
   - `metadata-db-password`: Azure SQL Database password
   - `postgres-password`: Neon PostgreSQL password
2. **Initialize Source Databases & Files**:
   - Run [create_source_tables.sql](SourceData/postgres/create_source_tables.sql) on Neon PostgreSQL.
   - Upload `SourceData/adls_csv/Initial_load/*` to the ADLS `source` container under `insurance_providers/` and `lab_results/`.
3. **Initialize Control Metadata**:
   - Run [create_control_tables.sql](MetadataQueries/create_control_tables.sql) against your Azure SQL Database.
4. **Configure Databricks Workspace & Unity Catalog**:
   - Ensure catalog `adb_caresync`, external volume `/Volumes/adb_caresync/landing/landing_volume` (mapped to the ADLS `landing` container), and schemas `bronze`, `silver`, and `gold` exist.
   - Deploy notebooks under `/caresync-repo/caresync-adb-repo/` (with Gold scripts in `/caresync-repo/caresync-adb-repo/Gold/`).
   - Run [Prepare calendar table.ipynb](AzureDataBricks/Prepare%20calendar%20table.ipynb) once to create `adb_caresync.silver.calendar`.
5. **Configure ADF Global Parameters & Run**:
   - Set ADF global parameters `env`, `email_receipent`, and `logic_apps_url` for [PL_SEND_EMAIL.json](AzureADF/pipeline/PL_SEND_EMAIL.json).
   - Trigger `PL_MASTER` for the initial load.
6. **Simulate Incremental Loads**:
   - Run [run_incremental_load.sql](SourceData/postgres/run_incremental_load.sql) (and later [run_incremental_load_round_2.sql](SourceData/postgres/run_incremental_load_round_2.sql)) on Neon PostgreSQL.
   - Upload files from `SourceData/adls_csv/Incremental_load/` to ADLS `source` and re-trigger `PL_MASTER`.

---

## Known Configuration Notes

Before deploying or running in production, review these items observed in the current definitions (details in [summary.md](summary.md#7-verified-observations--potential-issues-in-current-files)):
- `PL_SEND_EMAIL.json`: Failed-count query uses `adf_run_id='@{pipeline().parameters.adf_run_id}c'` (extra trailing `c`), which prevents accurate failure detection.
- `PL_SOURCE_TO_SILVER_INNER.json`: Postgres sink references `DS_ADLS_Parquet` instead of `DS_ADLS_Parquet1`, `Set Start Time` uses 12-hour `hh` format (`yyyy-MM-dd_hh:mm:ss`), and `Update watermark` writes `SYSUTCDATETIME()` rather than max source watermark.
- `LS_PostgreSql1.json`: The `database` property contains a trailing space.
