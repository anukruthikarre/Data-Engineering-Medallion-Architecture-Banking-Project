# Data-Engineering-Medallion-Architecture-Banking-Project

## Summary
An end-to-end, metadata-driven data engineering project for a retail bank. Data from an Azure SQL Database and CSV files in cloud storage is ingested into **Bronze**, cleaned and merged into **Silver**, and modelled into business-ready **Gold** tables on Databricks. The whole flow is orchestrated by Databricks Jobs, tracked in an audit table, and ends with an automatic email summary of every run.


## Table of contents

1. [Business problem](#1-business-problem)
2. [Solution overview](#2-solution-overview)
3. [Architecture](#3-architecture)
4. [Tech stack](#4-tech-stack)
5. [Data sources](#5-data-sources)
6. [Metadata framework](#6-metadata-framework)
7. [Medallion layers](#7-medallion-layers)
8. [Jobs and pipelines](#8-jobs-and-pipelines)
9. [Email notification](#9-email-notification)
10. [Data engineering concepts demonstrated](#10-data-engineering-concepts-demonstrated)
11. [Repository structure](#11-repository-structure)
12. [How to run the project](#12-how-to-run-the-project)
13. [Final outcome](#13-final-outcome)

---

## 1. Business problem

NeoBank keeps its data in separate systems:

- Core banking data (customers, accounts, transactions, branches) sits in **Azure SQL Database**.
- Credit bureau reports and payment gateway logs arrive as **CSV files** in cloud storage.

This causes several problems:

| Problem | Impact |
| --- | --- |
| Data is spread across two kinds of source with different formats | Analysts cannot answer questions that need both, such as a customer's balance together with their credit risk |
| No single, trusted view of a customer or a branch | Teams build their own reports and the numbers do not match |
| Every new table needs new pipeline code | Slow to extend, and hard to maintain |
| No record of what ran, when, or whether it worked | Failures are found late, and there is no audit trail |
| Source data changes every day | Reloading everything each time is slow and costly |

## 2. Solution overview

A **Medallion (Bronze, Silver, Gold) lakehouse** on Databricks, driven by **metadata** instead of hard-coded pipelines:

- **One generic set of notebooks** ingests every table. What to load, from where, and how (merge, append or full reload) is read from metadata tables.
- **Incremental loading** with watermarks, so each run reads only new or changed rows.
- **Auditing** of every table in every run, with status, record counts and errors.
- **Orchestration** with Databricks Jobs: nested jobs, loops over the metadata, and one master job that runs everything from source to email.
- **Gold tables** that answer the main business questions: branch performance, customer 360, daily KPIs, risk and channel summaries.

## 3. Architecture

![Architecture](07_Images/1.architecture.png)

| Stage | What happens |
| --- | --- |
| Sources | Azure SQL Database (4 core banking tables) and Blob storage (2 CSV feeds) |
| Ingestion | JDBC connection for SQL Server, Auto Loader for CSV files |
| Transformation | Bronze (raw, append only), Silver (cleaned, merged), Gold (business tables), all Delta tables |
| Governance | Unity Catalog for tables, volumes, schemas and secrets |
| Control | Databricks Jobs for orchestration, metadata tables for configuration and auditing |
| Consumption | Dashboards, Genie (natural-language questions on the data) and an email summary after each run |

## 4. Tech stack

| Area | Technology |
| --- | --- |
| Platform | Databricks (serverless compute) |
| Storage format | Delta Lake |
| Languages | PySpark, Spark SQL, Python |
| Source systems | Azure SQL Database, Azure Blob Storage (CSV) |
| Ingestion | JDBC, Databricks Auto Loader (`cloudFiles`) |
| Governance | Unity Catalog (catalog, schemas, volumes), Databricks Secret Scopes |
| Orchestration | Databricks Jobs: Run Job tasks, For each tasks, task values and parameters |
| Notification | Python `smtplib` with Gmail SMTP |
| Consumption | Databricks Dashboards, Genie |
| Version control | Git and GitHub |

## 5. Data sources

![Source tables](07_Images/2.source%20tables.png)

### Azure SQL Database (schema `banking`)

| Table | Key | Relationships | Description |
| --- | --- | --- | --- |
| `branches` | `branch_code` | | Bank branches |
| `customers` | `customer_id` | `branch_code` refers to `branches` | Customer details |
| `accounts` | `account_id` | `customer_id` refers to `customers` | Accounts and balances |
| `transactions` | `txn_id` | `account_id` refers to `accounts` | Account transactions |

### CSV files (Blob storage)

| Feed | Contents |
| --- | --- |
| `credit_bureau_reports` | Credit score, risk grade, external active loans and overdue amounts per customer |
| `payment_gateway_logs` | Gateway name, device type, gateway status and processing time per transaction |

The CSV files are loaded into a Unity Catalog volume (`banking.source.volume`), which stands in for the Blob container. Historical and incremental files are provided in [`02_Blob_Storage`](02_Blob_Storage).

## 6. Metadata framework

The pipeline is controlled by four tables in `banking.metadata`. Adding a new table to the platform means adding rows to these tables, not writing a new pipeline.

![Metadata framework](07_Images/3.metadata%20framework.png)

| Table | Purpose |
| --- | --- |
| `tables` | One row per table to process: source system, source schema and table, source path, target layer, Bronze, Silver and Gold schemas, active flag and load order |
| `table_parameters` | Settings per table in key-value form: `load_type`, `primary_key`, `watermark_column` |
| `table_watermarks` | The last watermark value processed for each table, used for incremental loads |
| `pipeline_runs` | The audit log: run id, table id, layer, start and end time, status, number of records, error message |

![Metadata tables description](07_Images/4.Metadata%20tables%20description.png)

### How tables are configured

| Tables | Source | Load type | Notes |
| --- | --- | --- | --- |
| `customers`, `accounts` | SQL Server | `MERGE` | Matched on the primary key, using a watermark column for incremental reads |
| `transactions` | SQL Server | `APPEND` | New rows are added using a watermark |
| `branches` | SQL Server | `FULL` | Small table, reloaded fully, so it has no watermark |
| `credit_bureau_reports` | Blob (CSV) | `MERGE` | Incremental files picked up by Auto Loader |
| `payment_gateway_logs` | Blob (CSV) | `APPEND` | Incremental files picked up by Auto Loader |
| 5 Gold tables | Silver | Full rebuild | Registered with Silver as the source system and Gold as the target layer |

`load_order` makes sure tables are processed in a sensible order, with Gold tables after the Silver tables they depend on.

### Watermarks

Watermarks start at `1900-01-01 00:00:00`, so the first run loads everything. After a successful Silver load, the watermark moves to the highest value just processed, and the next run reads only newer rows.

![Watermark table movement](07_Images/5.watermark%20table%20movement.png)

## 7. Medallion layers

### Bronze: raw data, full history

Notebook: [`03_Source_to_Bronze.ipynb`](04_Source_To_Silver/03_Source_to_Bronze.ipynb)

![Source to Bronze](07_Images/6.Source%20to%20Bronze.png)

- Runs once per table, driven by the metadata passed in by the job.
- **SQL Server tables** are read over JDBC. The query is wrapped as a subquery, and connection details come from a Databricks secret scope.
- **CSV files** are read with Auto Loader (`cloudFiles`). The schema is inferred and stored in a schema location, and a checkpoint records which files were already processed. It runs with `trigger(availableNow=True)`, so it processes every new file and then stops.
- Adds an `insert_timestamp` column and **appends** to a Delta table in `banking.bronze`, so the full history is kept.
- Creates (or resets) the audit row in `pipeline_runs` as `INPROGRESS`, and marks it `FAILED` with the error message if the load raises an error.

### Silver: cleaned, current data

Notebook: [`04_Bronze_to_Silver.ipynb`](04_Source_To_Silver/04_Bronze_to_Silver.ipynb)

![Bronze to Silver](07_Images/7.Bronze%20to%20Silver.png)

- Reads Bronze. For `MERGE` and `APPEND` tables, only rows newer than the saved watermark are read.
- Adds `insert_timestamp` and `update_timestamp` audit columns.
- Writes to `banking.silver` according to the load type:

| Load type | Behaviour |
| --- | --- |
| First load (table missing) | Creates the Silver table |
| `FULL` | Overwrites the table, allowing schema changes |
| `APPEND` | Appends the new rows |
| `MERGE` | Delta `MERGE` on the primary key: update matching rows, insert new ones |

- Updates the watermark to the maximum watermark value of the batch.
- Uses `try`, `except` and `finally` so the audit row is always closed with the end time, record count and error message.

### Gold: business-ready tables

Notebooks: [`05_Silver_To_Gold/gold_transformations`](05_Silver_To_Gold/gold_transformations) and the driver [`01_Silver_to_Gold_Driver.ipynb`](05_Silver_To_Gold/01_Silver_to_Gold_Driver.ipynb)

![Silver to Gold](07_Images/8.Silver%20to%20Gold.png)

Each Gold table is rebuilt from Silver with `CREATE OR REPLACE TABLE ... AS SELECT`, written in Spark SQL.

| Gold table | What it answers | Built from |
| --- | --- | --- |
| `branch_performance` | Customers, accounts, deposits and transactions per branch | branches, customers, accounts, transactions |
| `customer_360` | One view of each customer: accounts, balances, transactions, latest credit report and a value segment (`HIGH_VALUE`, `MEDIUM_VALUE`, `LOW_VALUE`) | customers, branches, accounts, transactions, credit_bureau_reports |
| `daily_bank_kpi` | Daily transaction totals next to bank-wide customer, account, balance and credit metrics | transactions, customers, accounts, credit_bureau_reports |
| `risk_customer_summary` | Customers, average credit score, external loans and overdue amounts per risk grade | credit_bureau_reports |
| `transaction_channel_summary` | Transactions, successes, failures and average processing time per date, gateway and device type | transactions, payment_gateway_logs |

Techniques used include pre-aggregation to avoid row multiplication in joins, a window function (`ROW_NUMBER`) to pick the latest credit report per customer, `COALESCE` for missing values and `CASE` expressions for segmentation.

The **driver notebook** runs one Gold notebook for the table it is given, using `dbutils.notebook.run`. It writes the audit row, reads the row count returned by the child notebook, records the final status, and fails the task if the transformation failed.

## 8. Jobs and pipelines

Everything is orchestrated with Databricks Jobs on serverless compute.

![Master pipeline](07_Images/master%20pipeline%201.png)

| Job | What it does |
| --- | --- |
| `NeoBank_Source_to_Silver` | Reads the list of tables for a source system, then loops over them. For each table it runs an inner job: read parameters, Source to Bronze, Bronze to Silver. Tables run one at a time, in load order |
| `NeoBank_Source_to_Silver_Inner_Job` | Three notebook tasks for one table: `Get_list_of_Paramters` (notebook 02), `Source_to_Bronze_Ingestion` (03), `Bronze_to_Silver_Ingestion` (04) |
| `NeoBank_Silver_to_Gold` | Reads the Gold table list, then loops over it with the driver notebook inside the loop. Gold tables run in parallel (concurrency 4) |
| `NeoBank_MasterPipeline` | Runs all of the above, then sends the email |

### How the jobs pass data

- A first task runs [`01_Read_tables_list`](04_Source_To_Silver/01_Read_tables_list.ipynb) and returns the active tables for the chosen `source_system`, ordered by `load_order`, as a **task value** (`table_metadata`).
- A **For each** task loops over that list. Each element is passed to the next task as `{{input}}`.
- [`02_Read_table_parameters`](04_Source_To_Silver/02_Read_table_parameters.ipynb) turns a table's rows in `table_parameters` into a dictionary and returns it as another task value (`table_parameters`). The next tasks read it with `{{tasks.<task>.values.table_parameters}}`.
- The job parameters `run_id` and `source_system` are pushed down to every task. They let the same job run for SQL Server, Blob or Silver tables.
- A For each task can contain only one task, so the three notebooks that process one table are placed in an **inner job**, which the loop runs with a Run Job task. The Gold loop needs only one notebook, so it has no inner job.

### Master pipeline

![Master pipeline: Source_to_Silver_blob](07_Images/master%20pipeline%201.png)
![Master pipeline: Source_to_Silver_sqlserver](07_Images/master%20pipeline%202.png)
![Master pipeline: Silver_to_Gold](07_Images/master%20pipeline%203.png)
![Master pipeline: Send_Email](07_Images/master%20pipeline%204.png)

| Task | Runs | Parameters | Depends on |
| --- | --- | --- | --- |
| `Source_to_Silver_blob` | `NeoBank_Source_to_Silver` | `run_id = {{job.run_id}}`, `source_system = blob` | none |
| `Source_to_Silver_sqlserver` | `NeoBank_Source_to_Silver` | `run_id = {{job.run_id}}`, `source_system = sqlserver` | none |
| `Silver_to_Gold` | `NeoBank_Silver_to_Gold` | `run_id = {{job.run_id}}`, `source_system = silver` | both Source to Silver tasks (run if all done) |
| `Send_Email` | `01_Send_Email` notebook | `run_id = {{job.run_id}}` | `Silver_to_Gold` (run if all done) |

`{{job.run_id}}` is generated by Databricks for each run, so every table in one run shares a `run_id` and the audit table can be filtered by run.

## 9. Email notification

Notebook: [`01_Send_Email.ipynb`](06_Email_Notification/01_Send_Email.ipynb)

After each run, the notebook reads that run's rows from `pipeline_runs`, joins them to `tables` for the table names, works out an overall status (`FAILED` if any table failed, otherwise `SUCCESS`), builds an HTML summary table and sends it by email over SMTP. The Gmail credential is stored in the secret scope, not in the notebook.

![Email notification](07_Images/9.Email%20Notification.png)

This gives more detail than standard job notifications: status, start and end time, record count and error message for every table.

## 10. Data engineering concepts demonstrated

| Concept | Where it is used |
| --- | --- |
| Medallion architecture | Bronze, Silver and Gold layers as Delta tables |
| Metadata-driven pipelines | Generic notebooks configured by the `tables` and `table_parameters` tables |
| Incremental loading | Watermark columns and the `table_watermarks` table |
| Multiple load strategies | `MERGE` (upsert), `APPEND` and `FULL` in one notebook |
| Delta Lake | Delta tables, `MERGE` with `whenMatchedUpdateAll` and `whenNotMatchedInsertAll`, schema overwrite |
| Batch and file ingestion | JDBC reads from Azure SQL and Auto Loader for CSV files |
| Auto Loader | `cloudFiles` format, schema location, checkpoints, `availableNow` trigger |
| Audit logging and observability | `pipeline_runs` with status, counts and error messages, plus idempotent update-or-insert of audit rows on reruns |
| Error handling | `try`, `except`, `finally` blocks and re-raising errors so jobs show failures |
| Secrets management | Databricks secret scope for the SQL connection and the email credential |
| Data governance | Unity Catalog catalog, schemas and volumes |
| Orchestration | Databricks Jobs with dependencies, run conditions and parameters |
| Dynamic workflows | Task values, For each loops, `{{input}}` and nested jobs |
| Data modelling | Normalised sources, dimensional-style business tables and customer segmentation |
| Advanced SQL | CTEs, window functions, conditional aggregation, `COALESCE`, `CASE`, multi-table joins |
| Reusability | One set of notebooks for every table and every source |
| Monitoring and alerting | Automatic email summary of each pipeline run |

## 11. Repository structure

```
.
├── 01_SQL Server/                  # Azure SQL scripts
│   ├── 01_Create_Tables.sql
│   └── 02_Insert_Historical_data.sql
├── 02_Blob_Storage/                # CSV files (historical and incremental)
│   ├── credit_bureau_reports_1.csv
│   ├── credit_bureau_reports_2_incremental.csv
│   ├── payment_gateway_logs_1.csv
│   └── payment_gateway_logs_2_incremental.csv
├── 03_Setup_Metadata/
│   └── 01_Setup_metadata.ipynb     # Creates and fills the metadata tables
├── 04_Source_To_Silver/
│   ├── 01_Read_tables_list.ipynb
│   ├── 02_Read_table_parameters.ipynb
│   ├── 03_Source_to_Bronze.ipynb
│   └── 04_Bronze_to_Silver.ipynb
├── 05_Silver_To_Gold/
│   ├── gold_transformations/       # One notebook per Gold table
│   └── 01_Silver_to_Gold_Driver.ipynb
├── 06_Email_Notification/
│   └── 01_Send_Email.ipynb
├── 07_Images/                      # Diagrams and screenshots used in this README
└── README.md
```

## 12. How to run the project

1. **Create the source database.** In an Azure SQL Database, run the scripts in `01_SQL Server` to create the tables and load the historical data. Allow the Databricks compute to reach the SQL server in its firewall settings.
2. **Prepare Databricks.** Create the catalog `banking` in Unity Catalog and a volume `banking.source.volume`.
3. **Store the secrets.** Create the secret scope `banking-scope` with the secrets `sqlserver-connection-json` (host, port, database, user, password, driver) and `gmail_api_key` (an app password for the sending Gmail account).
4. **Add the CSV files.** Create the folders `credit_bureau_reports` and `payment_gateway_logs` in the volume and upload the historical CSV files into them.
5. **Set up metadata.** Run `03_Setup_Metadata/01_Setup_metadata.ipynb`.
6. **Create the jobs** in this order, using the settings in [section 8](#8-jobs-and-pipelines): `NeoBank_Source_to_Silver_Inner_Job`, `NeoBank_Source_to_Silver`, `NeoBank_Silver_to_Gold`, then `NeoBank_MasterPipeline`.
7. **Run `NeoBank_MasterPipeline`.** It loads both sources, builds the Gold tables and sends the email.
8. **Test incremental loads.** Add new rows to SQL Server and upload the incremental CSV files to the volume folders, then run the master pipeline again. Only new data is processed.

## 13. Final outcome

- A fully automated pipeline that moves data from two kinds of source to **6 Silver tables and 5 Gold tables** with a single job run.
- **Incremental loading**, so reruns process only new or changed data.
- **Reusable and extensible**: a new table is added through metadata rows, with no new pipeline code.
- **Auditable**: every table in every run has a status, record count and error message in `pipeline_runs`.
- **Observable**: one summary email per run, with details for every table.
- **Analytics-ready**: Gold tables for branch performance, customer 360, daily KPIs, risk and transaction channels, ready for dashboards and natural-language queries in Genie.
