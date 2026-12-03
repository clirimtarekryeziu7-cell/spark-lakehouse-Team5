# CorpTech Enterprise Lakehouse — Learning Resources & Official Documentation Guide

This guide curates official documentation, foundational papers, and engineering concepts for every technology used in **`spark-lakehouse-starter`** (**Apache Spark 3.5.5**, **Delta Lake 3.3.0**, **Apache Airflow 2.10.5**, **DuckDB**, **Streamlit**, **Docker Compose**, **Cloudflare R2**, and **DevSecOps CI**).

Use it alongside the reference mini-pipeline (`spark_jobs/bronze/ingest_clients.py`, `spark_jobs/silver/transform_clients.py`), `docs/STUDENT_ASSIGNMENT.md`, and `docs/SANITY_CHECKS.md`.

---

## Quick Study Roadmap by Project Phase

| Project Phase | Starter Modules | Core Concepts & What to Read First |
| :--- | :--- | :--- |
| **Phase 0: Environment & Landing Data** | `docker-compose.yml`, `.env.example`, `scripts/download_data.py` | Docker Compose networking & volumes, Cloudflare R2 S3-compatible API & SHA-256 manifests |
| **Phase 1: Bronze Layer (Raw Ingestion)** | `spark_jobs/bronze/*.py` | Lakehouse Medallion Bronze philosophy, explicit Spark schemas (`StructType`), `replaceWhere` partition overwrites |
| **Phase 2: Silver Layer, SCD2 & Skew** | `spark_jobs/silver/*.py` | Kimball SCD Type 2 intervals, Spark SQL window functions (`lag`, `lead`, `row_number`, `last(..., ignorenulls=True)`), Adaptive Query Execution (AQE), Broadcast Join vs. Key Salting, Spark History Server UI |
| **Phase 3: Data Quality & Quarantine** | `dq/framework.py`, `dq/checks.py` | Zero silent data loss, quarantine pattern (`dq_reasons`), Hard (`ERROR`) vs. Soft (`WARN`) pipeline gates, structured audit logs |
| **Phase 4: Gold Marts & ML Features** | `spark_jobs/gold/*.py` | Star-schema grain design, point-in-time interval joins, safe aggregations, preventing temporal/target leakage in ML feature tables |
| **Phase 5: Orchestration & Backfills** | `dags/medallion_daily_dag.py` | Airflow DAGs, Jinja templates (`{{ ds }}`, `{{ run_id }}`), idempotent tasks, pools & concurrency during backfills |
| **Phase 6: Reporting, Testing & CI** | `reporting/*.py`, `tests/*.py`, `.github/workflows/ci.yml` | DuckDB `delta_scan`, Streamlit + Plotly dashboards, `pytest`, `uv`, Ruff, Gitleaks, Semgrep OSS, Trivy |

---

## Component-by-Component Overview & Reference Links

### 1. Data Lakehouse, Medallion Architecture & Dimensional Modeling

- **What It Is:**
  - The **Data Lakehouse** combines low-cost open object/file storage from data lakes (Parquet files) with ACID transactions, schema enforcement, and governance traditionally found in data warehouses.
  - The **Medallion Architecture** (`Bronze → Silver → Gold`) organizes pipelines into progressive quality tiers: **Bronze** (raw immutable history), **Silver** (cleansed, deduplicated, conformed entities and facts), and **Gold** (business-level marts and ML feature tables).
  - **Kimball Dimensional Modeling & Slowly Changing Dimensions (SCD Type 2)** provide the formal patterns for tracking attribute history (`valid_from`, `valid_to`, `is_current`) so historical facts join accurately to the state valid at transaction time.
- **How We Use It in This Project:**
  - Every dataset enters `lakehouse/bronze/` untouched with `_batch_date`, `_ingested_at`, and `_source_file`, moves to `lakehouse/silver/` (or `lakehouse/silver_quarantine/`), and feeds the 5 Gold tables (`gold_project_profitability`, `gold_department_finance`, `gold_client_engagement`, `gold_hr_enps_analytics`, `gold_employee_churn_features`).
  - `silver_employees_scd2` tracks changes in `department`, `role`, `hourly_rate_eur`, `is_active`, `termination_date`, and `churn_type` for point-in-time labor costing.
- **Key Concepts to Master:**
  - Multi-hop data lineage (`Bronze → Silver → Gold`) and why Bronze avoids lossy type casting.
  - Closed `[valid_from, valid_to]` vs. half-open `[valid_from, valid_to)` SCD2 intervals and NULL-safe change detection across consecutive snapshots.
  - Choosing deterministic table grains (for example `(project_id, year_month)` vs. `(emp_id)`).
- **Official & Foundational Links:**
  - Databricks Glossary — Data Lakehouse: https://www.databricks.com/glossary/data-lakehouse
  - Databricks Glossary — Medallion Architecture: https://www.databricks.com/glossary/medallion-architecture
  - Databricks Docs — What Is the Medallion Lakehouse Architecture?: https://docs.databricks.com/aws/en/lakehouse/medallion
  - CIDR 2021 Foundational Paper (*Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics*, Armbrust et al.): https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf
  - Kimball Group — Dimensional Modeling Techniques: https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/
  - Kimball Group — Slowly Changing Dimension Types (Design Tip #152): https://www.kimballgroup.com/2013/02/design-tip-152-slowly-changing-dimension-types-0-4-5-6-and-7/

---

### 2. Apache Spark & PySpark (`3.5.5`)

- **What It Is:**
  - Distributed compute engine for large-scale batch ETL, SQL transformations, window analytics, and machine learning.
- **How We Use It in This Project:**
  - All Bronze ingestion (`spark_jobs/bronze/`), Silver cleansing (`spark_jobs/silver/`), Gold aggregations (`spark_jobs/gold/`), and automated DQ checks (`dq/`) run on PySpark `3.5.5` inside the `spark-master` / `spark-worker` Docker cluster (initialized via `spark_jobs/common/spark_session.py`).
- **Key Concepts to Master:**
  - Explicit schemas (`StructType`, `StructField`), multiline JSON vs. JSONL parsing, and complex types (`explode`, `from_json`, `get_json_object`).
  - **Window functions:** `Window.partitionBy(...).orderBy(...)` for deterministic deduplication (`row_number`), change detection (`lag`/`lead`), and weekend FX forward-filling (`F.last(..., ignorenulls=True).over(rowsBetween(unboundedPreceding, 0))`).
  - **Join strategies & Skew Mitigation:** `F.broadcast(...)` for small dimensions (`clients`), Sort-Merge Joins, **Adaptive Query Execution (AQE)** skew join handling, and Key Salting to solve the `VIP_CORP_001` (~45%) skew bottleneck.
  - **Observability:** Inspecting stages, task duration skew, shuffle read/write bytes, and memory/disk spill in the **Spark History Server** (`http://localhost:18080`).
- **Official Links:**
  - PySpark `3.5.5` API Reference: https://spark.apache.org/docs/3.5.5/api/python/index.html
  - Spark `3.5.5` SQL Programming Guide: https://spark.apache.org/docs/3.5.5/sql-programming-guide.html
  - Spark `3.5.5` Performance Tuning (Caching, Joins, AQE & Skew): https://spark.apache.org/docs/3.5.5/sql-performance-tuning.html
  - Spark `3.5.5` Web UI Guide (Jobs, Stages, SQL/DataFrame & Executors): https://spark.apache.org/docs/3.5.5/web-ui.html
  - Spark `3.5.5` Monitoring & History Server Configuration: https://spark.apache.org/docs/3.5.5/monitoring.html

---

### 3. Delta Lake (`3.3.0`)

- **What It Is:**
  - An open-source storage framework that adds ACID transactions, scalable metadata handling (`_delta_log`), schema enforcement/evolution, and time travel on top of Apache Parquet files.
- **How We Use It in This Project:**
  - Every Lakehouse zone (`bronze/*`, `silver/*`, `silver_quarantine/*`, `gold/*`, and `dq/dq_audit_results`) is stored as a Delta Lake table so repeated batch runs and backfills never leave half-written files or duplicate partitions.
- **Key Concepts to Master:**
  - **Idempotent partition overwrites:** `.option("replaceWhere", f"_batch_date = '{batch_date}'")` with `.partitionBy("_batch_date")`.
  - **Selective DML (`DELETE` + `APPEND`, `MERGE INTO`):** Updating or deleting specific `_batch_date` scopes (used in `transform_clients.py` quarantine and `write_audit_results`) and implementing SCD Type 2 upserts via `DeltaTable.merge()`.
  - **Schema Management:** Avoiding unwanted drift with explicit schemas vs. controlled `overwriteSchema`.
- **Official & Research Links:**
  - Delta Lake Quick Start: https://docs.delta.io/latest/quick-start.html
  - Delta Lake Batch Reads & Writes (`replaceWhere`, partitioning, schema options): https://docs.delta.io/latest/delta-batch.html
  - Delta Lake Table Deletes, Updates & Merges (`DeltaTable.delete`, `merge`): https://docs.delta.io/latest/delta-update.html
  - PVLDB 2020 Paper (*Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores*, Armbrust et al.): https://www.vldb.org/pvldb/vol13/p3411-armbrust.pdf

---

### 4. Apache Airflow (`2.10.5`)

- **What It Is:**
  - A workflow orchestration platform for authoring, scheduling, monitoring, and backfilling Directed Acyclic Graphs (DAGs) of pipeline tasks.
- **How We Use It in This Project:**
  - `dags/medallion_daily_dag.py` (`medallion_daily_pipeline`) orchestrates the full daily chain: `sense_landing_files >> bronze_ingest >> dq_bronze_gate >> silver_transform >> dq_silver_gate >> gold_marts >> dq_gold_gate >> refresh_reporting_layer`.
- **Key Concepts to Master:**
  - **DAG & TaskGroup structure:** Separating domain pipelines into parallel tasks and enforcing Wave A → Wave B ordering inside `silver_transform`.
  - **Parameterization via Jinja:** Passing `{{ ds }}` (`--batch-date`) and `{{ run_id }}` cleanly so every run targets an exact logical date instead of `datetime.now()`.
  - **Idempotency & Backfills:** Running `airflow dags backfill --start-date ... --end-date ...` across the 14-day slice, the full 200-day dataset, and the 70-day evaluation holdout without duplicating rows or overwhelming Docker worker memory (`max_active_runs`, Airflow Pools, `retries`, `execution_timeout`, and `on_failure_callback`).
  - **Lean DAG Parsing:** Never running Spark or heavy I/O at top-level import time inside DAG Python files.
- **Official Links:**
  - Airflow `2.10.5` Core Concepts — DAGs & DAG Runs: https://airflow.apache.org/docs/apache-airflow/2.10.5/core-concepts/dags.html
  - Airflow `2.10.5` DAG Runs & Backfill Mechanics: https://airflow.apache.org/docs/apache-airflow/2.10.5/core-concepts/dags.html#dag-runs
  - Airflow `2.10.5` Authoring & Scheduling Index: https://airflow.apache.org/docs/apache-airflow/2.10.5/authoring-and-scheduling/index.html
  - Airflow `2.10.5` Templates Reference (`{{ ds }}`, `{{ run_id }}`, macros): https://airflow.apache.org/docs/apache-airflow/2.10.5/templates-ref.html
  - Airflow `2.10.5` TaskFlow Tutorial: https://airflow.apache.org/docs/apache-airflow/2.10.5/tutorial_taskflow.html
  - Airflow `2.10.5` Frequently Asked Questions (including `ds` / execution patterns): https://airflow.apache.org/docs/apache-airflow/2.10.5/faq.html

---

### 5. Data Quality Engineering & The Quarantine Pattern

- **What It Is:**
  - Automated validation gates integrated into pipelines so bad upstream data is **detected, explained, isolated, and logged** instead of corrupting analytics or crashing unnecessarily on expected anomalies.
- **How We Use It in This Project:**
  - `dq/framework.py` provides `DQCheckResult`, `DQGateFailedError`, `write_audit_results()`, and `enforce_dq_gate()` persisting structured metrics into `lakehouse/dq/dq_audit_results`.
  - `dq/checks.py` holds the 5 student-implemented checks (`check_unique_key`, `check_non_empty_partition`, `check_scd2_no_overlaps`, `check_zero_null_eur`, `check_quarantine_ratio`).
- **Key Concepts to Master:**
  - **Hard (`ERROR`) vs. Soft (`WARN`) gates:** Missing keys, overlapping SCD2 intervals, or `NULL` EUR conversions fail the pipeline (`DQGateFailedError`); elevated quarantine percentages (like `~19.2%` invalid rows in Days 1–14 `timesheets`) emit `WARN` and allow valid rows downstream.
  - **Quarantine Routing:** Collecting multiple violated rules per row into `dq_reasons: array<string>` and partitioning `silver_quarantine/*` by `_batch_date`.
  - **Weekend/Wave Awareness:** Distinguishing genuine missing files from expected empty schedules (Saturday/Sunday `fx_rates`, non-wave `employee_surveys`).
- **Project & Ecosystem References:**
  - Internal Starter Reference: `dq/framework.py`, `dq/checks.py`, `docs/STUDENT_ASSIGNMENT.md` (Section 4.3), `docs/SANITY_CHECKS.md`
  - Great Expectations Docs *(optional industry DQ framework mentioned in assignment)*: https://docs.greatexpectations.io/
  - Soda Core Docs *(optional industry DQ framework mentioned in assignment)*: https://docs.soda.io/

---

### 6. Reporting & BI Layer (`DuckDB` + `Streamlit` + `Plotly`)

- **What It Is:**
  - **DuckDB** is an embedded in-process analytical SQL engine with native **Delta Kernel** support (`delta_scan`), enabling fast BI queries over Delta Lake directories without starting a separate Spark driver.
  - **Streamlit** + **Plotly** render interactive multi-tab web dashboards in pure Python.
- **How We Use It in This Project:**
  - `reporting/db.py` handles DuckDB connections and exposes `table_exists()`, `get_table_row_count()`, and `read_delta_table()` using `delta_scan(...)`.
  - `reporting/app.py` serves on `http://localhost:8501` and requires 4 business/DQ tabs reading **strictly** from `lakehouse/gold/*` and `lakehouse/dq/dq_audit_results`.
- **Key Concepts to Master:**
  - Querying local Delta Lake transaction logs directly from DuckDB via `delta_scan('...')`.
  - Keeping business aggregation logic in Spark Gold marts rather than re-aggregating raw Bronze files inside Streamlit.
  - Building reactive filters, KPI summary cards, and interactive charts for Finance, HR/eNPS, CRM Skew/Latency, and DQ Health.
- **Official Links:**
  - DuckDB Documentation: https://duckdb.org/docs/
  - DuckDB Delta Extension (`delta_scan`, `INSTALL delta; LOAD delta;`): https://duckdb.org/docs/extensions/delta.html
  - Streamlit Documentation: https://docs.streamlit.io/
  - Plotly Python Graphing Library: https://plotly.com/python/

---

### 7. Bonus Track: Point-in-Time ML & NLP Analytics (`+10 pts`)

- **What It Is:**
  - Applying machine learning (employee churn prediction) or NLP (sentiment/topic analysis on survey text) directly on curated Lakehouse outputs.
- **How We Use It in This Project:**
  - `gold_employee_churn_features` defines a leak-free feature snapshot cut at **Day 17 / Wave 1** (`compa_ratio`, tenure, promotion lag, commute distance, early overtime/weekend hours, Wave 1 eNPS/drivers) paired with `churned_within_quarter` for training on the 200-day dev split and out-of-time evaluation on the 70-day holdout.
- **Key Concepts to Master:**
  - **Temporal / Target Leakage Prevention:** Never compute features using post-cutoff timesheets, post-termination snapshots, or Wave 2 surveys from the prediction horizon.
  - **Out-of-Time Evaluation & Metrics:** Reporting ROC-AUC, feature importances, and avoiding naive random splits when evaluating temporal attrition.
- **Official Links:**
  - Apache Spark `3.5.5` MLlib Guide: https://spark.apache.org/docs/3.5.5/ml-guide.html
  - scikit-learn Cross-Validation & Evaluation Guide: https://scikit-learn.org/stable/modules/cross_validation.html

---

### 8. Local Infrastructure, Cloud Storage & DevSecOps CI

- **What It Is:**
  - Reproducible multi-container local runtime (**Docker Compose**), S3-compatible dataset delivery (**Cloudflare R2**), modern Python packaging/linting (**`uv`**, **Ruff**, **`pytest`**), and automated security/code hygiene scanning in GitHub Actions (**Gitleaks**, **Semgrep OSS**, **Trivy**).
- **How We Use It in This Project:**
  - `docker-compose.yml` pre-packages Java 17, Spark, Delta JARs, Airflow, Postgres, and Streamlit; `scripts/download_data.py` downloads and SHA-256-verifies datasets from Cloudflare R2 via `boto3`.
  - `.github/workflows/ci.yml` runs `uv lock --check`, Ruff (`check` + `format --check`), `pytest`, full-history secret detection (**Gitleaks**), Python/Docker SAST (**Semgrep**), and CVE/IaC vulnerability scanning (**Trivy**) on every PR.
- **Official Links:**
  - Docker Compose Documentation: https://docs.docker.com/compose/
  - Cloudflare R2 Overview: https://developers.cloudflare.com/r2/
  - Cloudflare R2 S3-Compatible API Docs: https://developers.cloudflare.com/r2/api/s3/api/
  - `uv` Package & Project Manager (Astral): https://docs.astral.sh/uv/
  - Ruff Linter & Formatter (Astral): https://docs.astral.sh/ruff/
  - `pytest` Documentation: https://docs.pytest.org/
  - Gitleaks (Git Secret Scanner): https://github.com/gitleaks/gitleaks
  - Semgrep Documentation & OSS CI Setup: https://semgrep.dev/docs/ and https://semgrep.dev/docs/supported-languages/semgrep-ci/
  - Trivy Security Scanner Docs (Vulnerability, Secret & IaC): https://trivy.dev/latest/docs/

---

## Practical Study Tips for Student Teams

1. **Always check exact pinned versions:** This stack runs **Spark `3.5.5`**, **Delta Lake `3.3.0`**, and **Airflow `2.10.5`**. When looking up configuration flags or Airflow DAG parameters, verify you are reading the `3.5.5` / `2.10.5` docs rather than older 2.x or newer 3.x Airflow syntax.
2. **Pair documentation with the starter reference:** Before writing your own Bronze/Silver job, read `spark_jobs/bronze/ingest_clients.py`, `spark_jobs/silver/transform_clients.py`, and `tests/test_clients_pipeline.py` side-by-side with the Delta Lake `replaceWhere` and PySpark Window docs.
3. **Inspect the Spark History Server early:** Don't wait until the end of the project to open `http://localhost:18080` — use it while building `silver_crm_events` to watch stage task durations, shuffle read sizes, and disk spill in real time.
4. **Never commit `.env` or downloaded data:** Because **Gitleaks** scans full Git history in CI, double-check `git status` before every commit so instructor R2 credentials never enter your repository history.
