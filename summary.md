# CareSync Health Network (`caresync_adf`) — Technical Summary

> [!IMPORTANT]
> **Why This Project Exists:** CareSync Health Network spans internal hospital databases and external partner feeds. Combining them manually is slow, unscalable, and causes silent reporting errors. This project establishes an automated, metadata-driven Lakehouse platform that unifies all sources, scales via configuration, and alerts teams immediately when anything fails.

This document provides a comprehensive technical summary of every component, file, pipeline, SQL script, Databricks notebook, and data mapping in the `caresync_adf` repository.

---

## Why CareSync Exists: Background, Problem & Solution Approach

### Background
* **Internal hospital systems:** Hospitals store core `hospitals`, `doctors`, and `patients` records inside their own internal Neon PostgreSQL database.
* **External partner feeds:** Outside partners deliver daily `lab_results` and `insurance_providers` updates separately as CSV files in ADLS Gen2.
* **Manual consolidation gap:** Combining data from all of these sources manually is slow, repetitive, and error-prone.

### Problem
> [!WARNING]
> Without automation and observability, data stays fragmented and stakeholders only discover pipeline issues after downstream reports are already wrong.

* **Disconnected records:** Patient records, lab results, and insurance data reside in separate systems and do not align automatically.
* **No scalable onboarding:** New hospitals, doctors, and partner files keep getting added, but there is no easy, repeatable way to onboard new data sources.
* **Silent staleness:** Reports become outdated, and nobody notices ingestion gaps or failures until business/clinical reports are already inaccurate.

### Solution Approach
> [!TIP]
> Every architectural decision in `caresync_adf` maps directly to solving these three operational problems:

1. **Metadata-Driven Ingestion (Solves Onboarding & Source Diversity):**
   * Azure Data Factory reads `ctrl.table_config` and `ctrl.watermark` in Azure SQL Database to ingest both PostgreSQL tables and ADLS CSV files via `FULL`, `APPEND`, and `MERGE` (incremental) patterns—allowing new tables or feeds to be onboarded through configuration rows rather than custom pipelines.
2. **Step-by-Step Medallion Architecture in Databricks (Solves Siloed, Unaligned Data):**
   * Data progresses cleanly from **Landing** → **Bronze** (raw ingested history with audit timestamps) → **Silver** (verified, deduplicated/merged tables + calendar dimension) → **Gold** (business-ready tables: `patient_360`, `hospital_daily_summary`, `lab_test_trends` in Unity Catalog `adb_caresync`).
3. **Automated Audit Logging & Email Alerting (Solves Silent Failures):**
   * Every pipeline run and table load records its start/end time, status (`IN_PROGRESS`, `SUCCESS`, `FAILED`), and `records_written` in `ctrl.audit_log`, and `PL_SEND_EMAIL` sends a run status summary via Azure Logic Apps so issues are caught right away.

---

## 1. Repository Inventory

| Directory / File | Purpose |
| --- | --- |
| `README.md` | High-level project documentation, architecture, setup, and usage guide |
| `summary.md` | Detailed file-by-file technical reference (this document) |
| `AzureADF/publish_config.json` | ADF Git publish branch configuration (`adf_publish`, `enableGitComment: false`) |
| `AzureADF/linkedService/*.json` | 5 ADF Linked Services (ADLS Gen2, Azure Databricks, Azure SQL DB, Neon PostgreSQL, Azure Key Vault) |
| `AzureADF/dataset/*.json` | 4 ADF Datasets (Azure SQL, ADLS Parquet, ADLS Binary CSV, PostgreSQL) |
| `AzureADF/pipeline/*.json` | 6 ADF Pipelines (`PL_MASTER`, `PL_SOURCE_TO_SILVER_MAIN`, `PL_SOURCE_TO_SILVER_INNER`, `PL_SILVER_TO_GOLD`, `PL_SEND_EMAIL`, `test`) |
| `AzureDataBricks/Landing_to_Bronze.ipynb` | PySpark notebook: reads Landing Parquet/CSV from Unity Catalog Volume and appends to Bronze Delta tables |
| `AzureDataBricks/Bronze_to_Silver.ipynb` | PySpark notebook: reads Bronze slice by `landing_timestamp` and writes to Silver (`FULL`, `APPEND`, or `MERGE`) |
| `AzureDataBricks/Prepare calendar table.ipynb` | Spark SQL notebook: builds `adb_caresync.silver.calendar` (`1940-01-01` to `2030-12-31`) |
| `AzureDataBricks/Gold/NB_patient_360.py` | Databricks Python/SQL script: builds `adb_caresync.gold.patient_360` |
| `AzureDataBricks/Gold/NB_hospital_daily_summary.py` | Databricks Python/SQL script: builds `adb_caresync.gold.hospital_daily_summary` |
| `AzureDataBricks/Gold/NB_lab_test_trends.py` | Databricks Python/SQL script: builds `adb_caresync.gold.lab_test_trends` |
| `GoldSTTM/sttm_silver_to_gold.xlsx` | Source-to-Target Mapping (STTM) workbook v1.0 for the 3 Gold tables |
| `MetadataQueries/create_control_tables.sql` | Azure SQL DDL + seed data for `ctrl.table_config`, `ctrl.watermark`, and `ctrl.audit_log` |
| `MetadataQueries/drop_control_tables.sql` | FK-safe drop script for the `ctrl` tables |
| `MetadataQueries/insert_sample_audit_log.sql` | Sample `INSERT` statement for testing `ctrl.audit_log` |
| `SourceData/postgres/create_source_tables.sql` | Neon PostgreSQL DDL + initial seed generation (`hospitals`, `doctors`, `patients`) |
| `SourceData/postgres/run_incremental_load.sql` | Incremental DML round 1 (inserts + updates across all 3 Postgres tables) |
| `SourceData/postgres/run_incremental_load_round_2.sql` | Incremental DML round 2 (inserts + updates across all 3 Postgres tables) |
| `SourceData/adls_csv/Initial_load/*.csv` | Initial CSV extracts (`insurance_providers.csv`, `lab_results_2026_09_14_1329.csv`) |
| `SourceData/adls_csv/Incremental_load/*.csv` | Incremental CSV extracts (`insurance_providers.csv`, `lab_results_2026_09_14_1440.csv`) |

---

## 2. Source Data Layer (`SourceData/`)

### 2.1 Internal Hospital System — Neon PostgreSQL (`SourceData/postgres/`)

All tables live in schema `public` of the Neon PostgreSQL database.

1. **`create_source_tables.sql`** — Drops and recreates 3 tables, then populates synthetic data:
   - **`hospitals`** (`FULL` load):
     - Columns: `hospital_id` (PK, `SERIAL`), `hospital_name`, `city`, `state`, `hospital_type` (`General`, `Specialty`, `Teaching`, `Community`, `Regional`), `bed_count`, `created_at`, `updated_at`.
     - Seed volume: **50 rows** across 25 US city/state pairs.
   - **`doctors`** (`FULL` load):
     - Columns: `doctor_id` (PK, `SERIAL`), `first_name`, `last_name`, `specialty` (12 specialties), `hospital_id` (FK -> `hospitals.hospital_id`), `phone_number`, `created_at`, `updated_at`.
     - Seed volume: **500 rows** (10 doctors per hospital).
   - **`patients`** (`MERGE` load; `watermark_column = updated_at`, `merge_keys = patient_id`):
     - Columns: `patient_id` (PK, `SERIAL`), `first_name`, `last_name`, `date_of_birth`, `gender` (`M`/`F`), `city`, `state`, `registered_hospital_id` (FK -> `hospitals.hospital_id`), `insurance_provider_id` (logical FK 1–25 referencing `insurance_providers.csv`), `created_at`, `updated_at`.
     - Seed volume: **5,000 rows** (100 patients per hospital).

2. **`run_incremental_load.sql`** (Round 1):
   - Inserts 1 new hospital (`Riverside Specialty Hospital`, Nashville, TN) and 2 doctors (`Sophia Mitchell`, `Liam Turner`).
   - Updates `hospital_id = 1` (`bed_count + 25`, `hospital_type = 'Regional'`) and `doctor_id = 1` (`specialty = 'Emergency Medicine'`).
   - Inserts 3 new patients (`Ava Bennett`, `Noah Carter`, `Mia Reed`) and updates `patient_id = 1` and `patient_id = 2500` with refreshed `updated_at = CURRENT_TIMESTAMP`.

3. **`run_incremental_load_round_2.sql`** (Round 2):
   - Inserts 1 new hospital (`Lakeside Community Hospital`, Orlando, FL) and 2 doctors (`Grace Morgan`, `Ethan Collins`).
   - Updates `hospital_id = 2` (`bed_count + 30`, `hospital_type = 'Teaching'`) and `doctor_id = 2` (`specialty = 'Gastroenterology'`).
   - Inserts 3 new patients (`Isabella Hayes`, `Lucas Foster`, `Chloe Parker`) linked to Lakeside Community Hospital, and updates `patient_id = 2` and `patient_id = 3500`.

### 2.2 External Partner Feeds — ADLS CSV (`SourceData/adls_csv/`)

- **`insurance_providers.csv`** (`FULL` load):
  - Columns: `insurance_provider_id,provider_name,provider_type,contact_email,coverage_region`
  - `Initial_load/insurance_providers.csv`: **25 rows** (26 lines including header).
  - `Incremental_load/insurance_providers.csv`: **30 rows** (31 lines including header).
- **`lab_results_*.csv`** (`APPEND` load):
  - Columns: `lab_result_id,patient_id,hospital_id,doctor_id,test_name,test_date,result_value,result_unit,result_status,reported_at`
  - `Initial_load/lab_results_2026_09_14_1329.csv`: **8,228 rows** (8,229 lines including header; `lab_result_id` starting at 1).
  - `Incremental_load/lab_results_2026_09_14_1440.csv`: **20 rows** (21 lines including header; `lab_result_id` starting at 8229).

---

## 3. Metadata & Control Framework (`MetadataQueries/`)

Target database: Azure SQL Database (configured via `LS_AzureSqlDatabase`), schema `ctrl`.

### 3.1 Tables (`create_control_tables.sql`)

1. **`ctrl.table_config`**
   - Primary key: `table_id` (`INT IDENTITY(1,1)`).
   - Drives both `SOURCE_TO_SILVER` and `SILVER_TO_GOLD` stages.
   - Columns: `source_system`, `source_schema_name`, `source_table_name`, `source_file_format`, `source_path`, `bronze_table_name`, `silver_table_name`, `gold_table_name`, `load_type` (`FULL` | `APPEND` | `MERGE`), `watermark_column`, `merge_keys`, `stage` (`SOURCE_TO_SILVER` | `SILVER_TO_GOLD`), `is_active`, `created_timestamp`, `updated_timestamp`.
   - Seeded with **8 active rows**:
     - **5 `SOURCE_TO_SILVER` rows**:
       | `table_id` | `source_system` | `source_table_name` | `load_type` | `watermark_column` | `merge_keys` | `source_path` |
       | --- | --- | --- | --- | --- | --- | --- |
       | 1 | `neon_postgres` | `hospitals` | `FULL` | `NULL` | `NULL` | `NULL` |
       | 2 | `neon_postgres` | `doctors` | `FULL` | `NULL` | `NULL` | `NULL` |
       | 3 | `neon_postgres` | `patients` | `MERGE` | `updated_at` | `patient_id` | `NULL` |
       | 4 | `adls_csv` | `lab_results` | `APPEND` | `reported_at` | `NULL` | `lab_results` |
       | 5 | `adls_csv` | `insurance_providers` | `FULL` | `NULL` | `NULL` | `insurance_providers` |
     - **3 `SILVER_TO_GOLD` rows** (`source_system = 'silver'`, `load_type = 'FULL'`):
       - `gold_table_name`: `patient_360`, `hospital_daily_summary`, `lab_test_trends`.

2. **`ctrl.watermark`**
   - Columns: `table_id` (PK, FK -> `ctrl.table_config`), `watermark_value`, `last_updated_timestamp`.
   - Seeded for `load_type IN ('APPEND', 'MERGE')` (`patients` and `lab_results`) with initial value `'1900-01-01T00:00:00'`.

3. **`ctrl.audit_log`**
   - Columns: `audit_id` (`INT IDENTITY(1,1)` PK), `adf_run_id`, `table_id` (FK -> `ctrl.table_config`), `stage` (`SOURCE_TO_SILVER` | `SILVER_TO_GOLD`), `status` (`SUCCESS` | `FAILED` | `IN_PROGRESS`), `records_written`, `start_time`, `end_time`, `created_timestamp`.

### 3.2 Utility Scripts
- **`drop_control_tables.sql`**: Drops `ctrl.audit_log`, `ctrl.watermark`, and `ctrl.table_config` in foreign-key-safe order.
- **`insert_sample_audit_log.sql`**: Inserts 1 sample `IN_PROGRESS` row (`adf_run_id = '123'`, `table_id = 1`, `stage = 'SOURCE_TO_SILVER'`).

---

## 4. Azure Data Factory (`AzureADF/`)

### 4.1 Linked Services (`AzureADF/linkedService/`)

| Name | Type | Target / Configuration | Auth / Key Vault Secrets |
| --- | --- | --- | --- |
| `lS_AzureKeyVault1` | `AzureKeyVault` | `https://<key-vault-name>.vault.azure.net/` | Managed Identity (default) |
| `LS_ADLS` | `AzureBlobFS` | `https://<storage-account>.dfs.core.windows.net/` | Managed Identity / default |
| `LS_AzureSqlDatabase` | `AzureSqlDatabase` | `<sql-server>.database.windows.net` / `<sql-db>` (SQL Auth) | AKV secret `metadata-db-password` |
| `LS_PostgreSql1` | `PostgreSqlV2` | `<neon-host>:5432` / `<postgres-db>` (`sslMode: 2`) | AKV secret `postgres-password` |
| `LS_AzureDatabricks` | `AzureDatabricks` | `https://<databricks-workspace>.azuredatabricks.net` (existing cluster) | AKV secret `adb-token` |

### 4.2 Datasets (`AzureADF/dataset/`)

| Name | Type | Linked Service | Parameters & Format |
| --- | --- | --- | --- |
| `AzureSqlTable1` | `AzureSqlTable` | `LS_AzureSqlDatabase` | None (used for SQL queries in Lookup activities) |
| `DS_PostgreSql` | `PostgreSqlV2Table` | `LS_PostgreSql1` | None (used with dynamic SQL query in Copy activity) |
| `DS_ADLS_Parquet1` | `Parquet` | `LS_ADLS` | `container`, `folder`; `snappy` compression |
| `DS_Csv_Binary` | `Binary` | `LS_ADLS` | `container`, `folder` (binary copy from `source` to `landing`) |

### 4.3 Pipelines (`AzureADF/pipeline/`)

1. **`PL_MASTER`** (Top-level orchestrator):
   - Runs **`Source to Silver Postgres`** (`PL_SOURCE_TO_SILVER_MAIN`, `source_system = 'neon_postgres'`) and **`Source to Silver ADLS csv`** (`PL_SOURCE_TO_SILVER_MAIN`, `source_system = 'adls_csv'`) in parallel, passing `@pipeline().RunId` as `adf_run_id`.
   - After both complete (`Completed`), runs **`Silver to Gold`** (`PL_SILVER_TO_GOLD`, passing `adf_run_id`).
   - After `Silver to Gold` completes (`Completed`), runs **`Send Email`** (`PL_SEND_EMAIL`, passing `adf_run_id`).

2. **`PL_SOURCE_TO_SILVER_MAIN`** (Parameters: `source_system`, `adf_run_id`):
   - **Lookup** (`Read Source Tables List`): Queries `ctrl.table_config` for `is_active = 1` and matching `source_system`.
   - **ForEach** (`Ingest All tables`, `isSequential: false` — runs tables in parallel):
     1. **Script** (`Insert In Progress Status`): Inserts `IN_PROGRESS` row into `ctrl.audit_log`.
     2. **ExecutePipeline** (`Ingest from Source to Silver`): Calls `PL_SOURCE_TO_SILVER_INNER` with `table_id` and `adf_run_id`.
     3. On failure of inner pipeline: runs **Script** (`Update Fialed Status`) to mark `ctrl.audit_log` as `FAILED` and **Fail** activity (`errorCode: "500"`).

3. **`PL_SOURCE_TO_SILVER_INNER`** (Parameters: `table_id`, `adf_run_id`; Variables: `start_time`, `watermarl_value`):
   - **Lookup** (`Read Table Details`): Reads the `ctrl.table_config` row for `table_id`.
   - **SetVariable** (`Set Start Time`): Formats `utcNow()` as `yyyy-MM-dd_hh:mm:ss` into `start_time`.
   - **IfCondition** (`Check load type`): If `load_type != 'FULL'`, looks up `watermark_value` from `ctrl.watermark` and stores it in `watermarl_value`.
   - **Switch** (`Check Source System`) on `source_system`:
     - `neon_postgres`: **Copy** (`Source to Landing Ingestion`) queries `PUBLIC.<source_table_name>` (appending `where <watermark_column> > '<watermarl_value>'` when not `FULL`) and writes Parquet to `landing/<source_system>/<source_table_name>/<start_time>`.
     - `adls_csv`: **Copy** (`Ingest CSV from source to Landing`) binary-copies from container `source` (`<source_path>`) to container `landing` (`<source_system>/<source_table_name>/<start_time>`) with `modifiedDatetimeStart = @variables('watermarl_value')`.
   - **DatabricksNotebook** (`Landing to Bronze`): Calls `/caresync-repo/caresync-adb-repo/Landing_to_Bronze`.
   - **DatabricksNotebook** (`Bronze to Silver`): Calls `/caresync-repo/caresync-adb-repo/Bronze_to_Silver`.
   - **Script** (`Update Success Status`): Updates `ctrl.audit_log` with `status = 'SUCCESS'`, `end_time = SYSUTCDATETIME()`, and `records_written = @activity('Bronze to Silver').output.runOutput`.
   - **IfCondition** (`Checking Load Type and Update Watermark`): If `load_type != 'FULL'`, sets `ctrl.watermark.watermark_value = SYSUTCDATETIME()`.

4. **`PL_SILVER_TO_GOLD`** (Parameter: `adf_run_id`):
   - **Lookup** (`Read Source Tables List`): Queries `ctrl.table_config` for `is_active = 1 and stage = 'SILVER_TO_GOLD'`.
   - **ForEach** (`Ingest All tables`, `isSequential: false`):
     1. **Script** (`Insert In Progress Status`): Inserts `IN_PROGRESS` row into `ctrl.audit_log` (`stage = 'SILVER_TO_GOLD'`).
     2. **DatabricksNotebook** (`Silver to Gold`): Calls `/caresync-repo/caresync-adb-repo/Gold/NB_@{item().gold_table_name}`.
     3. On success: **Script** (`Update Success Status`) updates `ctrl.audit_log` with `SUCCESS` and `records_written = runOutput`.
     4. On failure: **Script** (`Update Fialed Status`) updates `ctrl.audit_log` to `FAILED` and triggers **Fail** activity (`errorCode: "500"`).

5. **`PL_SEND_EMAIL`** (Parameter: `adf_run_id`; Global Parameters used: `env`, `email_receipent`, `logic_apps_url`):
   - **Lookup** (`Read All tables status`): `select * from ctrl.audit_log where adf_run_id = '@{pipeline().parameters.adf_run_id}'`.
   - **Lookup** (`Check overall failed count`): Counts non-`SUCCESS` rows in `ctrl.audit_log`.
   - Builds `email_subject` (`<env> | <SUCCESS|FAILED> | CARESYNC MASTER RUN`), `body_header`, `body_footer`, and JSON payload `logic_apps_body`.
   - **WebActivity** (`Send Email`): `POST`s JSON payload to `@pipeline().globalParameters.logic_apps_url`.

6. **`test`**: Standalone test pipeline copying `PUBLIC.hospitals` to `landing/test` using `DS_PostgreSql` and `DS_ADLS_Parquet1`.

---

## 5. Azure Databricks Medallion Processing (`AzureDataBricks/`)

Unity Catalog catalog: `adb_caresync` (`landing_volume` for Landing, schemas `bronze`, `silver`, `gold`).

1. **`Landing_to_Bronze.ipynb`**
   - Widgets: `source_system`, `table_name`, `landing_timestamp`, `source_file_format`.
   - Validates existence of `/Volumes/adb_caresync/landing/landing_volume/<source_system>/<table_name>/<landing_timestamp>/`; if missing, exits gracefully via `dbutils.notebook.exit(...)`.
   - Reads `csv` (`header=true`, `inferSchema=true`) when `source_file_format == "csv"`, else reads `parquet`.
   - Adds audit columns `landing_timestamp` (literal) and `insert_timestamp` (`current_timestamp()`).
   - Appends to Delta table `adb_caresync.bronze.<table_name>`.

2. **`Bronze_to_Silver.ipynb`**
   - Widgets: `landing_timestamp`, `table_name`, `merge_keys`, `load_type`.
   - Reads `adb_caresync.bronze.<table_name>` filtered by `landing_timestamp`.
   - Adds `insert_timestamp` and `update_timestamp` (`current_timestamp()`).
   - Writes to `adb_caresync.silver.<table_name>` according to `load_type`:
     - `FULL`: `overwrite` mode.
     - `APPEND`: `append` mode.
     - `MERGE`: Validates `merge_keys` exist in source DataFrame; creates table via `overwrite` if it does not exist, otherwise executes Delta `MERGE INTO ... WHEN MATCHED THEN UPDATE SET ... WHEN NOT MATCHED THEN INSERT ...` (preserving original `insert_timestamp` on matched updates).
   - Returns `str(updated_df.count())` via `dbutils.notebook.exit(...)` so ADF logs `records_written`.

3. **`Prepare calendar table.ipynb`** (Spark SQL)
   - Builds `adb_caresync.silver.calendar` via `sequence(TO_DATE('1940-01-01'), TO_DATE('2030-12-31'), INTERVAL 1 DAY)` with 34 date attributes (`date_key`, `date`, `year`, `quarter`, `month_of_quarter`, `month`, `month_name`, `month_name_short`, `year_month`, `year_month_key`, `week_of_year`, `year_week`, `day_of_month`, `day_of_year`, `iso_day_of_week`, `us_day_of_week`, `day_name`, `day_name_short`, boundary flags, period start/end dates, `is_leap_year`) plus validation queries.

4. **Gold Notebooks (`AzureDataBricks/Gold/`)** — all implement full rebuild (`CREATE OR REPLACE TABLE ... AS SELECT`) and exit with `str(record_count)`:
   - **`NB_patient_360.py`** -> `adb_caresync.gold.patient_360`
     - Grain: 1 row per patient (`silver.patients` driving table).
     - `LEFT JOIN`s `silver.hospitals`, `silver.insurance_providers`, and aggregated `silver.lab_results` (per `patient_id`).
     - Computes `age`, `total_tests`, `abnormal_test_count`, `critical_test_count`, `last_test_date`.
   - **`NB_hospital_daily_summary.py`** -> `adb_caresync.gold.hospital_daily_summary`
     - Grain: 1 row per hospital per day (`silver.lab_results` grouped by `hospital_id, test_date`).
     - `LEFT JOIN`s `silver.hospitals` and `silver.calendar` (`date_key`).
     - Computes `total_tests`, `unique_patients_tested`, `active_doctor_count`, `abnormal_test_count`, `critical_test_count`, `abnormal_rate_pct`, `critical_rate_pct`, and window functions `prev_day_total_tests` and `test_volume_change_pct` (`LAG` over `hospital_id` ordered by `summary_date`).
   - **`NB_lab_test_trends.py`** -> `adb_caresync.gold.lab_test_trends`
     - Grain: 1 row per `test_name` per calendar month (`silver.lab_results`).
     - `LEFT JOIN`s `silver.calendar` (`date_key` on month start) with `COALESCE` fallback for `month_name`.
     - Computes monthly test counts, abnormal/critical rates, and window functions `prev_month_abnormal_rate_pct` and `abnormal_rate_change_pct` (`LAG` over `test_name` ordered by `year, month`).

---

## 6. Gold Layer STTM (`GoldSTTM/sttm_silver_to_gold.xlsx`)

Version 1.0 workbook containing 4 tabs:
1. **`Overview & Conventions`**: Catalog `<catalog>`, source `silver`, target `gold`, notebook naming `NB_<gold_table_name>`, full rebuild (`CREATE OR REPLACE TABLE ... AS SELECT`), `LEFT JOIN` policy, and list of 6 silver source tables + 3 gold target tables.
2. **`patient_360`**: 16 target columns mapped from `patients`, `hospitals`, `insurance_providers`, and aggregated `lab_results`.
3. **`hospital_daily_summary`**: 14 target columns mapped from aggregated `lab_results`, `hospitals`, and `calendar` with `LAG()` day-over-day metrics.
4. **`lab_test_trends`**: 12 target columns mapped from monthly aggregated `lab_results` and `calendar` with `LAG()` month-over-month abnormal rate metrics.

---

## 7. Verified Observations & Potential Issues in Current Files

The following discrepancies were observed directly in the repository files and are documented here for operational awareness:

1. **`PL_SEND_EMAIL.json` (line 102)**: The failed count query has a trailing `c` inside the parameter interpolation:
   `where adf_run_id='@{pipeline().parameters.adf_run_id}c'` — this will never match actual `adf_run_id` values and will always return `0` failed rows.
2. **`PL_SOURCE_TO_SILVER_INNER.json` (line 375)**: The Postgres Copy activity sink references dataset `DS_ADLS_Parquet`, whereas the dataset defined in `AzureADF/dataset/` is named `DS_ADLS_Parquet1` (`DS_ADLS_Parquet1.json`).
3. **`PL_SOURCE_TO_SILVER_INNER.json` (line 46)**: `Set Start Time` uses `@formatDateTime(utcNow(),'yyyy-MM-dd_hh:mm:ss')` (`hh` = 12-hour clock without AM/PM, rather than `HH` 24-hour clock), which could cause folder name collisions between AM and PM runs on the same day.
4. **`PL_SOURCE_TO_SILVER_INNER.json` (line 295)**: `Update watermark` sets `ctrl.watermark.watermark_value = SYSUTCDATETIME()` rather than the maximum source `watermark_column` (`updated_at` / `reported_at`) or ADLS file modified time. Also, for `adls_csv`, `BinarySource` filters files using `modifiedDatetimeStart = @variables('watermarl_value')` (file modification timestamp in ADLS), whereas `ctrl.table_config` specifies `watermark_column = 'reported_at'`.
5. **`PL_SOURCE_TO_SILVER_INNER.json` (lines 246, 475)**: Variable is spelled `watermarl_value` (typo for `watermark_value`), and in `PL_SOURCE_TO_SILVER_MAIN.json` / `PL_SILVER_TO_GOLD.json` the failure script activity is named `Update Fialed Status`.
6. **`PL_SEND_EMAIL.json` (line 151)**: References ADF global parameter `email_receipent` (note spelling) alongside `env` and `logic_apps_url`; ADF global parameters are not stored inside `AzureADF/` JSON files and must be configured in the Data Factory Studio.
7. **`LS_PostgreSql1.json` (line 9)**: The `"database"` property value has a trailing space.
8. **`PL_SOURCE_TO_SILVER_MAIN.json` (line 21)**: Queries `ctrl.table_config WHERE is_active=1 and source_system='...'` without explicitly filtering `stage = 'SOURCE_TO_SILVER'` (works currently because Gold rows use `source_system = 'silver'`).
9. **`PL_SILVER_TO_GOLD.json` (line 110) & `PL_SOURCE_TO_SILVER_MAIN.json` (line 143)**: `Update Fialed Status` updates `ctrl.audit_log` filtering by `adf_run_id` and `table_id` without filtering by `stage` (currently safe because `table_id` is unique across stages).
10. **Landing-to-Bronze no-new-files handling**: If no files are copied to Landing (e.g., an incremental run with zero changed rows), `Landing_to_Bronze.ipynb` exits cleanly via `dbutils.notebook.exit("No new files...")`, after which `Bronze_to_Silver.ipynb` filters Bronze by `landing_timestamp` (returning `0` rows) and writes `0` rows.

