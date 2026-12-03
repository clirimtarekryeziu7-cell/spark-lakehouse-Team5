# Lakehouse Architecture Design Document

> **Instructions:** Complete each section below as you design and build your Medallion Lakehouse pipeline. Replace all `<!-- TODO: ... -->` placeholders with your concrete implementation choices, schema conventions, and Spark UI evidence. Refer to [`STUDENT_ASSIGNMENT.md`](./STUDENT_ASSIGNMENT.md) and [`SANITY_CHECKS.md`](./SANITY_CHECKS.md) for requirements.

---

## 1. System & Medallion Architecture Diagram

<!-- TODO: Expand this Mermaid diagram to reflect all 10 Bronze tables, your Silver cleansed & quarantine tables, the 5 Gold marts, DQ gates, Airflow orchestration, and the Streamlit/DuckDB reporting layer. -->

```mermaid
flowchart LR
    Landing["Landing Zone (./data/landing)"] --> Bronze["Bronze Layer (Delta - Raw)"]
    Bronze --> DQBronze{"DQ Bronze Gate"}
    DQBronze --> Silver["Silver Layer (Delta - Conformed)"]
    DQBronze --> Quarantine["Silver Quarantine (Delta)"]
    Silver --> DQSilver{"DQ Silver Gate"}
    DQSilver --> Gold["Gold Layer (5 Data Marts)"]
    DQSilver --> Audit["dq_audit_results (Delta)"]
    Gold --> DQGold{"DQ Gold Gate"}
    DQGold --> Reporting["Reporting Layer (Streamlit + DuckDB)"]
```

---

## 2. Storage Format & Partitioning Strategy

<!-- TODO: Document your Delta Lake directory structure, partitioning keys, and idempotent write strategy (e.g., overwrite vs. replaceWhere / Delta MERGE / delete+append by _batch_date). -->

| Layer | Path Pattern | Partition Column(s) | Write / Idempotency Strategy |
| :--- | :--- | :--- | :--- |
| **Bronze (Full Load)** | `lakehouse/bronze/<table>` | None | Overwrite snapshot |
| **Bronze (Daily Batch)** | `lakehouse/bronze/<table>` | `_batch_date` | Atomic `overwrite` + `replaceWhere _batch_date = DATE '<d>'` (`spark_jobs/common/io.py::replace_partition`). If an optional landing file is absent (weekend `fx_rates`, non-wave `employee_surveys`) the run is a no-op and Bronze is left untouched — a vanished/wiped landing file never erases raw history (a WARN is logged if Bronze already holds that date). A missing mandatory file fails the job. Withdrawing a delivered partition is a deliberate manual step (runbook §7). |
| **Silver** | `lakehouse/silver/<table>` | `_batch_date` for `silver_fx_rates_daily` (Finance); other tables: TODO | Atomic `replaceWhere _batch_date = DATE '<d>'` via `spark_jobs/common/io.py::replace_partition` for `silver_fx_rates_daily`; other tables: TODO |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | Atomic `replaceWhere` on `_batch_date` via `spark_jobs/common/io.py::replace_partition` (an empty batch clears the partition in the same commit). The reference `transform_clients.py` still uses delete + append; new Silver jobs should use the helper. |
| **Gold** | `lakehouse/gold/<table>` | <!-- TODO --> | <!-- TODO --> |
| **DQ Audit** | `lakehouse/dq/dq_audit_results` | `batch_date` | Delete `(batch_date, layer, table_name)` + append |

### 2.1 Bronze Table Contract (owner: Hnin)

Every Bronze table carries `_batch_date` (`date`), `_ingested_at` (`timestamp`), `_source_file` (`string`).
Text sources (CSV / JSON / JSONL) are read with **all-string** schemas — Bronze never casts; Silver applies types.
Malformed records are kept, not dropped: the row's raw text lands in `_corrupt_record` (all other columns NULL).
Schemas are importable constants in the ingest modules.
*Exception:* the prof-provided reference job `ingest_clients.py` is left unchanged, so `clients` has no
`_corrupt_record` and no header check; a malformed `clients.csv` row would be read with NULLs (Li's Silver job should
quarantine it).

| Bronze table | Job / schema constant | Columns (all `string` unless noted) | Notes |
| :--- | :--- | :--- | :--- |
| `clients` | `ingest_clients.py` / `CLIENTS_RAW_SCHEMA` | `client_id, client_name, tier` | Full load (reference job) |
| `projects` | `ingest_reference.py` / `PROJECTS_RAW_SCHEMA` | `project_id, client_id, budget_eur, status, _corrupt_record` | Full load |
| `survey_questions` | `ingest_reference.py` / `SURVEY_QUESTIONS_RAW_SCHEMA` | `question_id, dimension, scale_min, scale_max, prompt_text, _corrupt_record` | Full load |
| `employees` | `ingest_hr.py` / `EMPLOYEES_RAW_SCHEMA` | 15 source columns (`emp_id` … `snapshot_date`), `_corrupt_record` | Daily snapshot; empty CSV fields → NULL |
| `timesheets` | `ingest_hr.py` / `TIMESHEETS_RAW_SCHEMA` | `ts_id, emp_id, project_id, work_date (date), hours (double)` | Parquet — native types kept |
| `fx_rates` | `ingest_finance.py` / `FX_RATES_RAW_SCHEMA` | `rate_date, currency_from, currency_to, rate, _corrupt_record` | Weekdays only |
| `invoices` | `ingest_finance.py` / `INVOICES_RAW_SCHEMA` | `inv_id, client_id, project_id, amount, currency, issued_at, paid_at, _corrupt_record` | Raw ISO / `DD.MM.YYYY` strings; negative `amount` kept |
| `expenses` | `ingest_finance.py` / `EXPENSES_RAW_SCHEMA` | `exp_id, department, category, amount, currency, expense_date, _corrupt_record` | |
| `crm_events` | `ingest_crm_surveys.py` / `CRM_EVENTS_RAW_SCHEMA` | `event_id, client_id, event_type, timestamp, payload, _corrupt_record` | `payload` = raw JSON text (parse with `from_json` / `get_json_object`) |
| `employee_surveys` | `ingest_crm_surveys.py` / `EMPLOYEE_SURVEYS_RAW_SCHEMA` | `survey_id, emp_id, submitted_at, enps_score, overall_comment, answers, _corrupt_record` | `answers` = raw JSON array text; only on wave dates |

---

## 3. SCD Type 2 Design (`silver_employees_scd2`)

<!-- TODO: Document your SCD Type 2 design in detail:
1. Interval convention: Closed `[valid_from, valid_to]` vs. Half-open `[valid_from, valid_to)` and what sentinel value (e.g. `9999-12-31` or `NULL`) is used for `is_current = true`.
2. Tracked attributes (`department`, `role`, `hourly_rate_eur`, `is_active`, `termination_date`, `churn_type`).
3. How consecutive snapshots without attribute changes are collapsed or skipped.
4. Exact point-in-time join predicate used in `gold_project_profitability` when joining `silver_timesheets` on `work_date`.
-->

- **Interval Convention:** <!-- TODO: Closed or Half-open -->
- **Open-End Sentinel:** <!-- TODO: e.g. 9999-12-31 or NULL -->
- **Point-in-Time Join Condition:**
  ```sql
  -- TODO: Paste your exact SQL / PySpark join predicate between silver_timesheets and silver_employees_scd2
  ```

---

## 4. Near-Duplicate Tie-Breaker Policy

<!-- TODO: Document your deterministic tie-breaker rule (`Window.partitionBy(id).orderBy(...)`) for resolving exact and near-duplicates in `timesheets` (`ts_id`), `expenses` (`exp_id`), and `employee_surveys` (`survey_id`). Explain why it is deterministic across re-runs. -->

| Dataset | Business Key | Tie-Breaker Ordering Rule | Rationale |
| :--- | :--- | :--- | :--- |
| `timesheets` | `ts_id` | <!-- TODO --> | <!-- TODO --> |
| `expenses` | `exp_id` | <!-- TODO --> | <!-- TODO --> |
| `employee_surveys` | `survey_id` | <!-- TODO --> | <!-- TODO --> |

---

## 5. Spark Shuffle Skew Analysis (`crm_events` — `VIP_CORP_001`)

`VIP_CORP_001` accounts for roughly **45%** of all `crm_events` rows, causing severe skew during distributed joins/aggregations against `silver_clients`.

<!-- TODO: Document:
1. Baseline skewed run behavior (what went wrong / long tail task durations).
2. Skew mitigation technique implemented (e.g., Broadcast Join, Spark AQE skew join, or Key Salting — explain why and include Spark configs/salting factor).
3. Before vs. After metrics from the Spark UI / Spark History Server (`http://localhost:18080`).
4. Embed or link Spark UI screenshots saved under `docs/images/` (do not commit huge binaries if avoidable; keep compressed PNGs small).
-->

### Before vs. After Skew Mitigation Metrics

| Metric | Unoptimized (Skewed Shuffle Join) | Optimized (Your Strategy) |
| :--- | :---: | :---: |
| **Strategy / Config** | Sort-Merge Join (default) | <!-- TODO --> |
| **Stage Duration** | <!-- TODO --> | <!-- TODO --> |
| **Max Task Duration vs. Median** | <!-- TODO --> | <!-- TODO --> |
| **Max Shuffle Read Size per Task** | <!-- TODO --> | <!-- TODO --> |
| **Spill (Memory / Disk)** | <!-- TODO --> | <!-- TODO --> |

### Spark UI Screenshots

<!-- TODO: Add screenshots showing stage task summary / event timeline before and after optimization. -->
- **Baseline (Skewed):** `<!-- TODO: add screenshot link -->`
- **Optimized:** `<!-- TODO: add screenshot link -->`

---

## 6. Data Quality & Quarantine Architecture

<!-- TODO: List all Hard (`severity = ERROR`) and Soft (`severity = WARN`) checks implemented across Bronze, Silver, and Gold, along with quarantine routing rules and threshold justifications. -->

| Layer | Table | Check Name | Severity | Rule / Threshold | Action on Failure |
| :--- | :--- | :--- | :---: | :--- | :--- |
| Bronze | `employees`, `timesheets`, `invoices`, `expenses`, `crm_events` | `non_empty_partition` | `ERROR` | `_batch_date` partition has > 0 rows | Fail `dq_bronze_gate` |
| Bronze | `fx_rates` | `non_empty_partition` | `ERROR` | > 0 rows on weekdays; empty allowed Sat/Sun (§4.3 hard check). The ingest job only logs a WARN for a missing weekday file; this gate is what stops the pipeline, so the failure lands in `dq_audit_results`. A weekday holiday in the holdout would need a holiday allow-list here. | Fail `dq_bronze_gate` |
| Bronze | all tables with `_corrupt_record` (all except `clients`, `timesheets`) | `corrupt_records` | `WARN` | `_corrupt_record IS NOT NULL` count = 0 (malformed source rows kept in Bronze; "zero silent data loss") | Log; Silver quarantines them with `malformed_record` |
| Bronze | `clients`, `projects`, `survey_questions` | `non_empty_partition` | `ERROR` | Snapshot has > 0 rows | Fail `dq_bronze_gate` |
| Bronze | all 10 tables (`employee_surveys` only gets this one) | `row_count` | `INFO` | Always `PASS`; `total_count` = rows in the batch (feeds dashboard view 4) | Log only |
| Silver | `silver_clients` | `not_null_client_id` | `ERROR` | `client_id IS NOT NULL` (Reference sample) | Fail task |
| <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> |

---

## 7. Orchestration & Reporting Layer Design

<!-- TODO: Summarize your Airflow DAG schedule, task dependencies, retry/timeout policies, Gold mart refresh pattern, and how DuckDB reads Delta tables in Streamlit. -->
