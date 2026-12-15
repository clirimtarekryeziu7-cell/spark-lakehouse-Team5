# Lakehouse Architecture Design Document

How the CorpTech lakehouse is built and why. Requirements: [`STUDENT_ASSIGNMENT.md`](./STUDENT_ASSIGNMENT.md). How to run
it: [`runbook.md`](./runbook.md). Test results: [`qa_verification.md`](./qa_verification.md).

---

## 1. System & Medallion Architecture Diagram

The Airflow DAG `medallion_daily_pipeline` runs all steps from Bronze to `dq_gold_gate` as PySpark jobs for one `batch_date`. Each gate stops the run when an `ERROR` check failed, so the next layer
never reads bad data.

```mermaid
flowchart TD
    files["<b>Landing Zone</b><br/>10 datasets in data/landing"]
    sensor["<b>Airflow DAG starts</b><br/>sense_landing_files"]

    subgraph bronze["Bronze · raw, as delivered"]
        direction TB
        b_full["<b>Full load</b><br/>clients<br/>projects<br/>survey_questions"]
        b_daily["<b>Daily</b><br/>employees, timesheets<br/>fx_rates, invoices<br/>expenses, crm_events<br/>employee_surveys"]
    end

    g_bronze{"dq_bronze_gate"}

    subgraph silver["Silver · typed, deduplicated, EUR"]
        direction TB
        s_crm["<b>CRM</b><br/>silver_clients<br/>silver_projects<br/>silver_crm_events"]
        s_hr["<b>HR and eNPS</b><br/>silver_employees_scd2<br/>silver_timesheets<br/>silver_survey_responses<br/>silver_survey_answers"]
        s_fin["<b>Finance</b><br/>silver_fx_rates_daily<br/>silver_invoices<br/>silver_expenses"]
    end

    g_silver{"dq_silver_gate"}

    subgraph gold["Gold · 5 marts and 3 helper tables"]
        direction TB
        m_crm["<b>CRM</b><br/>gold_client_engagement"]
        m_hr["<b>HR and eNPS</b><br/>gold_hr_enps_analytics<br/>gold_employee_churn_features<br/>gold_hr_attrition<br/>gold_survey_comments"]
        m_fin["<b>Finance</b><br/>gold_project_profitability<br/>gold_project_profitability_summary<br/>gold_department_finance"]
    end

    g_gold{"dq_gold_gate"}
    quarantine[("silver_quarantine/*<br/>rejected rows<br/>+ dq_reasons")]
    audit[("dq_audit_results<br/>check results")]
    ui["<b>Dashboard</b><br/>Streamlit + DuckDB<br/>4 views"]

    files --> sensor --> bronze --> g_bronze --> silver --> g_silver --> gold --> g_gold --> ui
    silver -.-> quarantine
    g_bronze -.-> audit
    silver -.-> audit
    gold -.-> audit
    audit --> ui
```

Solid lines are the data flow, dotted lines are what is written on the side. The Silver and Gold jobs write their own check
results; `dq_silver_gate` and `dq_gold_gate` read them from `dq_audit_results` (§7.1).

---

## 2. Storage Format & Partitioning Strategy

Every table is a Delta table under `lakehouse/<layer>/<table>`. There are three ways to write. With each of them, running a
date again gives the same data (apart from timestamps, run ids and the random `comment_id`):

1. **Replace one partition** with `replaceWhere`: Bronze daily tables, Silver facts and most quarantine tables (by
   `_batch_date`), churn features (by `snapshot_wave`). One Delta commit, so a reader sees the old or the new partition,
   never half of it.
2. **Rebuild the whole table** and overwrite it: full-load tables, `silver_employees_scd2` with its quarantine, and the
   other Gold tables. They are computed again from all their input, so no MERGE is needed.
3. **Delete and append**: `dq_audit_results` (per date, layer and table) and `silver_quarantine/clients`. These are two
   commits, so a reader can miss the rows for a moment.

We partition by `_batch_date` because every re-run, backfill and holdout day works on exactly one date. The Gold tables are
small: on the 200 days the largest, `gold_client_engagement`, has 188,326 rows, so partitions would only create small
files.

| Layer | Path Pattern | Partition Column(s) | Write / Idempotency Strategy |
| :--- | :--- | :--- | :--- |
| **Bronze (Full Load)** | `lakehouse/bronze/<table>` | None | Overwrite snapshot |
| **Bronze (Daily Batch)** | `lakehouse/bronze/<table>` | `_batch_date` | Atomic `overwrite` + `replaceWhere _batch_date = DATE '<d>'` (`spark_jobs/common/io.py::replace_partition`). If an optional landing file is absent (weekend `fx_rates`, non-wave `employee_surveys`) the run is a no-op and Bronze is left untouched — a vanished/wiped landing file never erases raw history (a WARN is logged if Bronze already holds that date). A missing mandatory file fails the job. Withdrawing a delivered partition is a deliberate manual step (runbook §7). |
| **Silver** | `lakehouse/silver/<table>` | `_batch_date` for daily facts, none for dimensions | Facts: replace one date. Dimensions and history: rebuild and overwrite. Always after the `ERROR` checks pass. CRM tables: §2.2 |
| ↳ `silver_employees_scd2` | `lakehouse/silver/silver_employees_scd2` | None | Full recompute from all Bronze snapshots + overwrite, after the ERROR checks pass (§3). Quarantine `silver_quarantine/employees` is rebuilt with it (partitioned by `_batch_date`). |
| ↳ `silver_timesheets` | `lakehouse/silver/silver_timesheets` | `_batch_date` | Per batch: dedup + validate, ERROR checks, then `replace_partition` for `silver_quarantine/timesheets` and Silver (two commits; if the second fails, re-run the date). Quarantine rows keep the Bronze values after trimming (blank → NULL); the raw row stays in Bronze. Needs `silver_employees_scd2` (termination check) and `silver_projects` (`unknown_project_id`: a timesheet on a project Silver quarantined is quarantined too) first. |
| ↳ `silver_survey_responses`, `silver_survey_answers` | `lakehouse/silver/silver_survey_*` | `_batch_date` | Per batch (`transform_surveys.py`): ERROR checks, then `replace_partition` for both quarantine tables (`silver_quarantine/survey_responses`, `/survey_answers`) and both Silver tables (4 commits; if one fails, re-run the date). Non-wave dates clear their (empty) partitions. Needs `silver_employees_scd2` first (`unknown_emp_id`). Before the first wave (no Bronze table yet) the job is a no-op and writes no audit rows. Quarantine rows keep the Bronze values after trimming. **For Gold:** answers carry `survey_date` (and `survey_wave`), so filter or place them in time on that. Never inner-join them to responses: a response quarantined only for its eNPS value keeps its valid answers, which have no parent row in Silver (99 answers over the 200 days). **Upgrade:** a `silver_survey_answers` table built before `survey_date` existed rejects the new column. Re-run every loaded date once with `--conf spark.databricks.delta.schema.autoMerge.enabled=true`; until a date is re-run, its `survey_date` is NULL. |
| ↳ `silver_fx_rates_daily` | `lakehouse/silver/silver_fx_rates_daily` | `_batch_date` | Per batch: one row per currency pair for the batch date (calendar spine + forward-fill from rates dated on or before it), DQ gate, then `replace_partition`. Quarantine `silver_quarantine/fx_rates`. |
| ↳ `silver_expenses`, `silver_invoices` | `lakehouse/silver/silver_<table>` | `_batch_date` | Per batch: validate, dedup, EUR conversion, quarantine + audit, DQ gate, then `replace_partition` for Silver. Quarantine `silver_quarantine/expenses`, `silver_quarantine/invoices`. Run by `transform_invoices_expenses.py` (expenses first). Need `silver_fx_rates_daily`; invoices also need `silver_projects`. |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | Atomic `replaceWhere` on `_batch_date` via `spark_jobs/common/io.py::replace_partition` (an empty batch clears the partition in the same commit). The reference `transform_clients.py` uses delete + append: same result, but in two commits. |
| **Gold** | `lakehouse/gold/<table>` | None (churn features: `snapshot_wave`) | Rebuilt from all of Silver and overwritten after the `ERROR` checks pass (churn features: one wave replaced) |
| ↳ `gold_department_finance` | `lakehouse/gold/gold_department_finance` | None | Rebuilt from all of `silver_expenses`, `silver_timesheets` and `silver_employees_scd2` and overwritten after its DQ gate passes (re-running any date gives the same table). Headcount, billable hours, available hours (active employee-weekdays × 8, up to the latest `_batch_date` in `silver_timesheets` — not the run's `batch_date`, so re-running an old date gives the same numbers — and never from an employee's `termination_date` on) and `billable_utilization_pct` are department-level and repeat on each category row; NULL for a month with no HR data. Headcount counts everyone active in the department on any day of the month, so an employee who moved department counts in both (1,203 vs 1,200 employees on the 1–14 Jan 2026 slice); the HR view uses headcount on the first survey day instead. Weekend hours count as billable but weekends add no capacity, so utilization can exceed 100%. |
| ↳ `gold_project_profitability`, `gold_project_profitability_summary` | `lakehouse/gold/gold_project_profitability[_summary]` | None | Grain `(project_id, year_month)` and `project_id`. Rebuilt from all of `silver_invoices` (month of `issued_date`), `silver_timesheets` (month of `work_date`), `silver_employees_scd2` and `silver_projects`; both overwritten after one DQ gate. Labour cost uses the rate of the SCD2 version valid on the day: `ts.emp_id = emp.emp_id AND ts.work_date BETWEEN emp.valid_from AND emp.valid_to` (`spark_jobs/gold/labor.py`). A month with only revenue or only labour still gets a row (the missing side is 0). `gross_margin_pct` is NULL unless net revenue is at least 1 cent: with zero or negative net revenue (credit notes only) the ratio would show a loss as a profit, so the EUR margin is the figure to read. `budget_utilization_pct` = labour cost ÷ `budget_eur` × 100 (also as a running total per project), NULL when the budget is missing or ≤ 0. Two writes (monthly, then summary): if the second fails, re-run the date. |
| ↳ `gold_hr_enps_analytics`, `gold_hr_attrition`, `gold_survey_comments` | `lakehouse/gold/<table>` | None | Full recompute from Silver + overwrite, after the ERROR checks pass (small tables; any re-run gives the same result for the same Silver, except the random `comment_id`). Before the first survey wave (no survey rows in Silver, and none in Bronze up to the `batch_date`) the job is a no-op and writes no audit rows; if only Silver is missing it fails. See §2.3. |
| ↳ `gold_employee_churn_features` | `lakehouse/gold/gold_employee_churn_features` | `snapshot_wave` | One snapshot per survey wave (`--cutoff-wave`, default 1), atomic `replaceWhere snapshot_wave = N`; other waves untouched. Same rule before the first wave. See §2.3. |
| ↳ `gold_employee_churn_features_eval` | `lakehouse/gold/gold_employee_churn_features_eval` | `cutoff_date` | Later snapshots for the model test (`--cutoff-date`), same columns. Built by hand, not by the DAG. `replaceWhere cutoff_date = …`. See §2.3. |
| ↳ `gold_client_engagement` | `lakehouse/gold/gold_client_engagement` | None | Grain `(client_id, client_tier, event_type, event_date)`, `event_date` = UTC date of the event. Rebuilt from all of `silver_crm_events` and overwritten after its DQ gate passes (re-running any date gives the same table). `avg_api_latency_ms` and `p95_api_latency_ms` cover `api_call` only (NULL otherwise); `latency_sample_count` is the number of events behind them, so weight the mean by it when rolling up (a p95 cannot be rolled up). `rate_limited_count` = `api_call` events with HTTP 429. `critical_ticket_count` = `support_ticket` with `severity = 'critical'`. `pipeline_arr_delta_eur` is the open pipeline: an opportunity `(client_id, opportunity_id)` has many `contract_renewal` events. Repeated events carry a new amount for the same opportunity, so we take the latest as its current value (by `event_ts`, then `event_id`) and count it only in an open stage (`discovery`, `proposal`, `negotiation`); `closed_won` is excluded because a signed deal is no longer pipeline. The value sits on the date of that latest event, so a past date can change when a newer event arrives. An event without `opportunity_id` counts on its own. The assignment does not define this metric; `opportunity_id` alone is not used because one id is shared by many clients. |
| **DQ Audit** | `lakehouse/dq/dq_audit_results` | `batch_date` | Delete `(batch_date, layer, table_name)` + append |

### 2.1 Bronze Table Contract (owner: Hnin)

Every Bronze table carries `_batch_date` (`date`), `_ingested_at` (`timestamp`), `_source_file` (`string`).
Text sources (CSV / JSON / JSONL) are read with **all-string** schemas — Bronze never casts; Silver applies types.
Malformed records are kept, not dropped: the row's raw text lands in `_corrupt_record` (all other columns NULL).
Schemas are importable constants in the ingest modules.
*Exception:* the prof-provided reference job `ingest_clients.py` is left unchanged, so `clients` has no
`_corrupt_record` and no header check; a malformed `clients.csv` row would be read with NULLs, and `transform_clients.py`
quarantines it (`missing_client_id` / `missing_client_name`).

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

### 2.2 CRM Silver Table Contract (owner: Li)

| Silver table | Job | Write strategy | Key columns | Dedup (extra copies are quarantined) |
| :--- | :--- | :--- | :--- | :--- |
| `silver_clients` | `transform_clients.py` (reference job) | Full overwrite | `client_id, client_name, tier` | `client_id`: latest `_ingested_at`, then `client_name`, `tier`; extra copies go to quarantine |
| `silver_projects` | `transform_projects.py` | Full overwrite | `project_id, client_id, budget_eur (double), status` | `project_id`: latest `_ingested_at`, highest `budget_eur`, then `client_id`, `status` |
| `silver_crm_events` | `transform_crm_events.py` | `replaceWhere` on `_batch_date` | `event_id, client_id, client_name, client_tier, event_type, event_ts, event_date, payload_raw` and typed payload columns | `event_id` within the batch: earliest `event_ts`, then `client_id`, `event_type`, `payload_raw`, `_source_file`, `timestamp_raw` |

Payload columns by `event_type` (NULL for other types): `api_call` → `endpoint, status_code, latency_ms, region`;
`support_ticket` → `ticket_id, severity, module, sla_hours`; `page_view` → `path, referrer, duration_sec, device`;
`meeting_logged` → `meeting_type, attendees_count, outcome, next_step_days`;
`contract_renewal` → `opportunity_id, stage, arr_delta_eur, probability`.

**Unknown clients (one rule for both CRM tables):** a row whose `client_id` is not in `silver_clients` goes to
quarantine with `unknown_client_id`, in `silver_projects` and in `silver_crm_events` alike. So every Silver row has a
client and `gold_client_engagement` never has to handle a missing `client_tier`. Nothing is lost. The cost: if the
client dimension lags behind the events (or the client row is itself quarantined), those events stay out of Silver
until the dimension is fixed and the `batch_date` is re-run.

**Badly typed payload values:** a numeric attribute that cannot be typed (integer fields accept whole numbers only)
becomes NULL and is counted by `payload_field_types` (WARN). A payload that lacks, or leaves blank, a field of its own
`event_type` (the lists above) is counted by `payload_required_fields` (WARN). In both cases the event stays in Silver
and `payload_raw` keeps the original.

`event_id` dedup does not look across batches. `run_crm_range.py` runs the three CRM Silver jobs over a date range in
one SparkSession.

### 2.3 HR & eNPS Gold definitions (owner: Hnin)

Shared logic in `spark_jobs/gold/hr_common.py`, so all four marts use the same definitions:

| Concept | Definition |
| :--- | :--- |
| Survey wave window | First to last `survey_date` of the employees' first responses to the wave in `silver_survey_responses`. A second response weeks later does not stretch the wave, so it cannot move the churn cut-off (wave number parsed from `survey_id` in Silver). |
| One survey per employee and wave | Silver only WARNs when an employee has two valid responses in a wave, or when a `survey_id` arrives in two batches. Gold uses one: the latest `submitted_at`, with only its own answers (`one_survey_per_wave`), from the latest batch that has them. For the churn features the choice is made among the surveys known at the cut-off, so one delivered later never replaces an earlier one. Neither case occurs in the 200 days. |
| Employee attributes "as of" a date | The `silver_employees_scd2` version with `date BETWEEN valid_from AND valid_to`. Never `is_current` (that is the latest Bronze date and would leak the future). |
| Departure | Earliest `termination_date` across the employee's versions, with its `churn_type` (ties → latest version, deterministic). |
| Data horizon (`data_through`) | Latest `_batch_date` in `silver_timesheets` (a mandatory daily table). Labels and "window complete" flags use this, **not** the run's `batch_date`: re-running an old date never turns observed labels back to NULL, and a run whose Silver is behind never claims days it hasn't seen. |
| eNPS | `(promoters − detractors) ÷ respondents × 100` (SANITY_CHECKS §2.1), from valid responses; respondent placed by their version on `survey_date`. NULL without respondents. |
| Driver averages `avg_q02`…`avg_q10` | Mean `numeric_score` of valid `silver_survey_answers` (incl. answers of responses quarantined only for their eNPS value), cell taken on the answer's `survey_date`. `n_q02`…`n_q10` = answers behind each average; roll cells up as Σ(avg × n) ÷ Σ n, never by averaging averages. |
| Attrition rate | Headcount = active employees on `wave_start` (cell as of that day). This is a count on one day; the headcount in `gold_department_finance` is a separate metric with its own definition. Terminations = those of them who depart before `wave_start + 90 days` (incl. a termination later backdated to before `wave_start`: they were in the headcount), split by `churn_type`. Rate = terminations ÷ headcount (0–1). `attrition_window_complete = data_through >= wave_start + 89 days`. |
| `compa_ratio` | `hourly_rate_eur ÷ median(hourly_rate_eur)` of employees active on the same date in the same `(department, seniority_level)` (exact median). Buckets: `below_0.90`, `0.90-1.10`, `above_1.10`. |
| Churn cut-off | Day after the wave's last `survey_date` (wave 1 = Jan 9–16 → 2026-01-17, "day 17"). As-of date = cut-off − 1. Population = employees active on the as-of date. Every feature reads only data dated before the cut-off; timesheets, responses and answers must also have *arrived* before it (`_batch_date < cut-off`). Grain is `(emp_id, snapshot_wave)`: train on `snapshot_wave = 1`. |
| Churn model test | Train on wave 1 (labels until 2026-04-16), test on a snapshot with cut-off 2026-04-21: after the training labels end, and the last date whose 90 label days (until 2026-07-19) are in the 200 days. It uses the latest survey before the cut-off (wave 2). Wave 2 itself is not a test: its labels start on 2026-02-28, inside the training period. Most people are in both snapshots, with a different label period: the test shows how the model does later in the same company, not for another one. Two differences between the snapshots can lower the test score: the timesheet rates cover 16 days in training and about 110 days in the test (less noise), and the survey answers are 1–8 days old in training but about two months old in the test. |
| Churn model on the holdout | The holdout (`2026-07-20` to `2026-09-27`) has no surveys and only 70 days. So: cut-off 2026-07-20, wave 2 survey, 70 label days. This is another label than the 90 days in training, with fewer leavers and even older answers (about 5 months), so its ROC-AUC is not directly comparable with the test above; report it with its interval. |
| Churn models | `ml/train_churn_model.py` (scikit-learn): logistic regression, random forest, gradient boosting, all with fixed settings (logistic regression and random forest were tried once on the wave 1 period, never on the test), plus Isolation Forest as an unsupervised comparison that never sees a label. No random cross-validation, no tuning and no winner: churn depends on time, so models are only compared out-of-time, on the test. A time-based validation period would have to end before 2026-04-21, and only about 40 employees leave before then (the first on 2026-02-24), too few to tune or choose on. `ml/explore_churn_features.py` describes the training snapshot only (totals). Left out: `emp_id`, `manager_id`, `hourly_rate_eur` (already in `compa_ratio`) and the timesheet counts, which grow with the history; daily hours and the share of weekend days are used instead. Only ROC-AUC and feature importances are stored, never a score per employee, because the features contain survey answers. Related features (eNPS and Q02–Q10, tenure and time since promotion) share their importance, so each can look weaker than it is. |
| Churn label | `churned_within_quarter` = 1 if the employee departs on or before cut-off + 89 days (incl. a backdated termination: they were active on the as-of date); 0 once `data_through` reaches that day; **NULL** until then (`label_observed = false`), so "not yet observed" is never read as "stayed". |
| Comment privacy | `gold_survey_comments` has no `emp_id`, `survey_id` (embeds the employee number) or exact `survey_date` (only `survey_wave`). `comment_id = sha2(random per-run salt ‖ survey_id ‖ question_id)`: unique, not reversible, changes on every rebuild. Small groups (`attributes_suppressed = true`): attributes become NULL until the remaining ones cover the comments of at least 5 people in the wave. Step 1 `seniority_level` + `work_mode`, step 2 `enps_category`, step 3 `department`. Where `enps_category` is NULL, `numeric_score` of the Q01 and OVERALL rows is NULL too (it is the eNPS score). Not covered: what the text itself gives away; the other scores, which can be matched with cells of `gold_hr_enps_analytics` that have 1–4 respondents (the dashboard must hide those cells); the rows left over after a step, which can belong to fewer than 5 people because the 5 include people whose rows still show more attributes; older Delta versions of the table. |
| Small eNPS cells | `gold_hr_enps_analytics` keeps the assignment's grain, so a cell can be one person (33 of 87 cells have 1–4 respondents on the 14-day slice, 23 of 87 per wave on the 200 days). Dashboard view 2 rolls them up and shows no score or rate for a group of fewer than 5 people. If the hidden groups together are still fewer than 5, the next smallest group is hidden too, because total minus visible groups would reveal them. Filters could do the same (all work modes minus Hybrid minus Remote = Onsite), so grouping by seniority is only offered for the whole company, and compa-ratio only for all work modes. Comment scores are averages over the whole wave, whatever the filters, and only for texts written at least 5 times. This relies on every department × work mode and department × compa-ratio bucket having at least 5 people (smallest on the 14 days: 14 respondents and 18 employees); a smaller one could be calculated from other filter settings. Not covered: hidden groups that all gave the same kind of answer (total minus visible groups then shows it), and comparing with the eNPS group of the comments on the same page. These can still reveal the eNPS category of a small group, so the page is for HR only. |

Note: with only the 14-day slice, wave 1 looks complete on Jan 14, so the churn cut-off is 2026-01-15. On the full
200 days it is 2026-01-17 as the assignment specifies; no date is hard-coded.

---

## 3. SCD Type 2 Design (`silver_employees_scd2`)

Job: `spark_jobs/silver/transform_employees_scd2.py` (owner: Hnin). Output: `lakehouse/silver/silver_employees_scd2`
(unpartitioned, schema constant `SILVER_EMPLOYEES_SCD2_SCHEMA`).

- **Interval Convention:** **Closed** `[valid_from, valid_to]`. `valid_from` = first `snapshot_date` of the version;
  `valid_to` = the day before the next version's `valid_from`. Daily snapshots make whole days the natural unit, so
  a closed interval lets `BETWEEN` work directly.
- **Open-End Sentinel:** `valid_to = DATE '9999-12-31'` with `is_current = true` (not NULL, so range predicates
  need no `COALESCE`).
- **Tracked attributes:** `department`, `role`, `hourly_rate_eur`, `is_active`, `termination_date`, `churn_type`.
  A new version opens when the NULL-safe SHA-256 hash of these six (`_attr_hash`) differs from the same employee's
  previous valid snapshot. Consecutive unchanged snapshots collapse into one version; a revert (A → B → A) creates a
  new version each time. A departure (`is_active` → false, `termination_date` and `churn_type` set on the same day)
  is one version change.
- **Untracked attributes** (`full_name`, `seniority_level`, `work_mode`, `distance_km`, `manager_id`, `hire_date`,
  `last_promotion_date`) are taken from the first snapshot of each version. None of them changed in the 200-day data.
  If one changes while no tracked attribute does, the history keeps the old value; the `untracked_attribute_changed`
  WARN check (§6) counts those snapshots so a holdout change is visible.
- **Build strategy:** full recompute from all `bronze/employees` snapshots, then overwrite (≈1,200 employees × ≤270
  days). The result depends only on Bronze content, so re-running any `batch_date`, in any order, gives an identical
  table, and backfills need no MERGE logic.
- **Validation before history:** snapshot rows with a malformed record, NULL `emp_id`, bad `snapshot_date` (or one
  that differs from `_batch_date`), out-of-domain `department` / `seniority_level` / `work_mode` / `churn_type`,
  NULL `role`, non-numeric or ≤ 0 `hourly_rate_eur`, non-numeric or negative `distance_km`, NULL or unparseable `hire_date`, unparseable
  `last_promotion_date` / `termination_date`, or inconsistent termination fields (inactive without
  `termination_date` / `churn_type`, or active with them) go to `silver_quarantine/employees` with `dq_reasons`,
  partitioned by `_batch_date`. They are left out of the history, so the employee's previous version stays open
  across that day. Quarantine is rebuilt together with the history on every run, so every row left out of the
  history has a quarantine row, whichever dates were run.
- **Same-day duplicates:** if an employee appears more than once in one snapshot, the valid copy with the lowest
  `(_attr_hash, _row_hash)` is kept (`_row_hash` = hash of the whole Bronze row except `_ingested_at`, so the pick
  does not depend on row order); the other copies are quarantined as `duplicate_snapshot`. None in the 200-day data.
- **Publish order:** quarantine and `dq_audit_results` are written first; the SCD2 table is only overwritten after
  the ERROR checks pass, so a broken history is never published (`test_failed_gate_keeps_published_history`).
- **Using the table downstream:** it holds every version up to the latest Bronze date, and `is_current` means
  "latest in Bronze", not "as of `batch_date`". Point-in-time consumers (especially `gold_employee_churn_features`)
  must filter by date (`valid_from <= cutoff`, or `BETWEEN`), never by `is_current`, or they leak future data.
- **Point-in-Time Join Condition:**
  ```sql
  ts.emp_id = emp.emp_id
  AND ts.work_date BETWEEN emp.valid_from AND emp.valid_to
  ```
  At most one version matches per `(emp_id, work_date)` (enforced by `scd2_no_overlaps`), and exactly one from the
  employee's first snapshot onward, because versions are built contiguous (`valid_to` = next `valid_from` − 1 day).
  Use `emp.hourly_rate_eur` from that version for `labor_cost_eur`.

---

## 4. Near-Duplicate Tie-Breaker Policy

The datasets below (and `invoices`, `fx_rates`) use one pattern: `row_number()` over
`Window.partitionBy(<business key>).orderBy(<rule>)`, keep row 1 and send the other copies to quarantine. The result is the
same on every re-run because the last sort key is a hash of the source row: two rows can only tie if they are identical, and
then it does not matter which one wins. `silver_projects` and `silver_crm_events` sort by all their source columns instead,
with the same effect (§2.2).

| Dataset | Business Key | Tie-Breaker Ordering Rule | Rationale |
| :--- | :--- | :--- | :--- |
| `employees` (snapshot) | `(emp_id, snapshot_date)` | Valid copies only, `ORDER BY _attr_hash, _row_hash`; losers → quarantine `duplicate_snapshot` | `_row_hash` covers the whole Bronze row (minus `_ingested_at`), so the pick is unique and independent of row order. See §3. |
| `timesheets` | `ts_id` (within one `_batch_date`) | `ORDER BY` valid hours (`0 < hours <= 24`) first, non-NULL `project_id` first, `hours ASC`, then a hash of the whole source row; rank > 1 → quarantine `duplicate_ts_id` (plus any rule the copy also breaks) | Copies only ever differ in `hours` (by 0.25–1.5 h). A usable copy beats an unusable one; among usable copies the lower value is kept so labour cost is never overstated. The row hash makes the order total, so the result doesn't depend on file row order. No `ts_id` spans two batches in the 200 days, so per-batch dedup is enough (`cross_batch_duplicate_ts_id` WARN guards the holdout). |
| `expenses` | `exp_id` | `Window.partitionBy(exp_id).orderBy(_ingested_at DESC, _source_file DESC, amount ASC, _row_hash DESC)`, among the batch's valid rows; row 1 kept, the others go to `silver_quarantine/expenses` as `duplicate_exp_id` | The source repeats an `exp_id` inside one file with different amounts, so ingest time and file tie. The lower amount wins (never overstate cost, as HR does for timesheets); `_row_hash` (SHA-256 of the raw values, NULLs marked) differs for every distinct row and settles exact ties, so the same row wins on every re-run whatever the file order. Scope is one batch: ids embed the date, no `exp_id` appears in two daily files of the 200-day data, and the `cross_batch_duplicate_exp_id` WARN watches for it. `fx_rates` (`rate_date`, pair) and `invoices` (`inv_id`) use the same rule without the amount key. |
| `employee_surveys` | `survey_id` (within one `_batch_date`) | `ORDER BY` copy passing all response rules first, `submitted_at DESC`, then a hash of the whole source row; rank > 1 → quarantine `duplicate_survey_id` (plus any rule the copy also breaks) | All duplicates in the 14 days are exact copies; a resubmission is most plausibly a correction, so the latest wins. The row hash makes the order total. No `survey_id` spans two batches in the 200 days. Answers are exploded from the kept copy only. |

---

## 5. Spark Shuffle Skew Analysis (`crm_events` — `VIP_CORP_001`)

`VIP_CORP_001` accounts for roughly **45%** of all `crm_events` rows, causing severe skew during distributed joins/aggregations against `silver_clients`.

### Method

[`benchmark_crm_skew.py`](../spark_jobs/silver/benchmark_crm_skew.py) joins every `crm_events` Landing partition
(200 days, 601,497 events) to `silver_clients` (300 rows) on `client_id`, as a left join, and writes to Spark's `noop`
sink, so no Lakehouse table is touched. It runs on the Docker cluster with 8 shuffle partitions.

```bash
/opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/silver/benchmark_crm_skew.py --strategy baseline    # then: --strategy broadcast
```

### Baseline behaviour

With broadcast joins and AQE disabled, Spark runs a Sort-Merge Join that shuffles both sides by `client_id`. All
`VIP_CORP_001` rows hash to the same partition, so one of the 8 join tasks read **310,869 of 601,797 shuffle records
(51.7%)**, 7.8x the median task. The shuffle total is the 601,497 events plus the 300 client rows.

### Mitigation: Broadcast Join

`transform_crm_events.py` wraps the client dimension in `F.broadcast(...)`. Every executor receives a full copy of the
300-row table, so the events are joined where they are read and are never repartitioned by the skewed key.

- **Why not AQE skew join:** its default size threshold for a skewed partition (256 MB) is far above the 14.5 MiB
  partition seen here, so it would not split it.
- **Why not key salting:** it adds a salt column and replicates the dimension, which is unnecessary when the whole
  dimension is small enough to broadcast.

### Before vs. After Skew Mitigation Metrics

| Metric | Unoptimized (Skewed Shuffle Join) | Optimized (Broadcast Join) |
| :--- | :---: | :---: |
| **Strategy / Config** | Sort-Merge Join; `spark.sql.autoBroadcastJoinThreshold=-1`, `spark.sql.adaptive.enabled=false` | `F.broadcast(silver_clients)`; AQE at default |
| **Stage Duration** | ≈2.0 s (event scan + shuffle write 1.5 s, then join 0.5 s) | ≈1.1 s (single scan + join stage) |
| **Action Wall-Clock** (job console output) | 7.5 s | 5.2 s |
| **Records per Task, Max vs. Median** | 310,869 vs. 39,794 (**7.8x**) | 86,626 vs. 84,321 (**1.03x**) |
| **Max Task Duration vs. Median** | 220 ms vs. 62 ms (3.5x) | 619 ms vs. 198 ms (3.1x) |
| **Max Shuffle Read Size per Task** | 14.5 MiB (median 1.9 MiB) | 0 (events are not shuffled) |
| **Spill (Memory / Disk)** | 0 / 0 | 0 / 0 |

The compared stages differ in what they read: the baseline join stage reads shuffle data, while the broadcast stage reads
the Landing files directly, so its tasks do more work each.

Sources: records, shuffle sizes and task durations are in the two task-metric screenshots below; stage durations are in
the two stage-list screenshots (the millisecond values behind them, and the zero spill, come from the History Server
REST API, `/api/v1/applications/<app-id>/stages`, apps `app-20261203133443-0023` and `app-20261203133501-0024`). The
wall-clock row is the `RESULT` line the benchmark printed and is not visible in any screenshot. The benchmark was run
before unknown clients were moved to quarantine; it measures the join itself, which that change does not alter.

**Limits of this measurement.** Each strategy was run once, and at this data size the absolute times are a few seconds, so
treat the timing difference as indicative. The robust result is the record distribution and the removal of the event
shuffle. The task-duration ratio barely changed: in the broadcast run the record counts are balanced, so its slower tasks
are not explained by data volume (we suspect start-up overhead but did not verify it). Broadcasting also only helps while
the dimension fits in memory, and it does not remove skew from later wide operations keyed on `client_id` (for example a
Gold aggregation).

### Spark UI Screenshots

**Baseline (skewed), join stage:**

![Baseline Sort-Merge Join task metrics](images/crm_skew_baseline.png)

**Optimized (broadcast), scan + join stage:**

![Broadcast Join task metrics](images/crm_skew_broadcast.png)

**Stage lists (durations):** baseline stages 7 and 8, broadcast stage 5.

![Baseline stage list](images/crm_skew_baseline_stages.jpg)

![Broadcast stage list](images/crm_skew_broadcast_stages.jpg)

---

## 6. Data Quality & Quarantine Architecture

`table_name` in `dq_audit_results` is the output table's name for every check a job writes, quarantine checks
included (e.g. `silver_timesheets`, not `timesheets`), so the DQ dashboard shows one row per table.
`quarantine_ratio` is every quarantined row (rule violations and duplicate copies) ÷ the rows the job read for the
batch (§4.3 wording); tables with duplicates also report them separately as `duplicate_rate`.

**Hard and soft checks.** An `ERROR` check means the table would be wrong (missing key, duplicate key, lost rows, missing
rate). Silver and Gold jobs write the result to `dq_audit_results` and stop before they publish the table, so the last good
version stays. Bronze is already written when its gate runs; that gate stops Silver from reading it. A `WARN` check means the
data is usable but somebody should look. The table is published and the warning shows on dashboard view 4.

**Quarantine routing.** A row that breaks a rule goes to `silver_quarantine/<table>` with all its reasons in `dq_reasons`.
`row_reconciliation` (`ERROR`) checks that no source row is lost between Bronze and the split into valid and quarantined
rows. For FX rates and employees, "valid" means the source rows before they are filled forward or collapsed into versions.
For survey answers it covers the answers of the kept responses; answers of a duplicate response stay in its quarantined row.

**Why these limits.** Rates were measured on the 200 landing days unless noted.

| Limit | Value | Reason |
| :--- | :--- | :--- |
| `quarantine_ratio` | > 8% → `WARN` | Set by the assignment (§4.3). It counts duplicates, so `expenses` (about 9% duplicates) and `timesheets` (about 27% quarantined on the 14 days: 6,340 invalid `ts_id`s with our tie-breaker, 19.2% of all distinct ids, plus 3,317 extra copies) warn on most days. That is a property of the source, and a warning does not stop the run |
| `duplicate_rate`, HR and surveys | > 5% → `WARN` | Our choice. `timesheets` (about 9% extra copies) are above it on almost every day, surveys on about half of the survey days. It shows the share of duplicates separately from rule violations |
| `duplicate_rate`, Finance | > 15% → `WARN` | `expenses` have about 9% duplicates by design, between 4.0% and 14.9% a day. 15% is just above the highest normal day |
| `missing_written_comments` | > 5% → `WARN` | Blank comments are valid. About 0.8% are blank on the 14 days, so 5% points to a delivery problem |
| Counts of unusual rows (e.g. unknown employee, key in two batches) | > 0 → `WARN` | Each one is worth a look, but the table is still correct |
| Keys, schema, reconciliation | > 0 → `ERROR` | One wrong key or lost row already makes a total wrong |

| Layer | Table | Check Name | Severity | Rule / Threshold | Action on Failure |
| :--- | :--- | :--- | :---: | :--- | :--- |
| Bronze | `employees`, `timesheets`, `invoices`, `expenses`, `crm_events` | `non_empty_partition` | `ERROR` | `_batch_date` partition has > 0 rows | Fail `dq_bronze_gate` |
| Bronze | `fx_rates` | `non_empty_partition` | `ERROR` | > 0 rows on weekdays; empty allowed Sat/Sun (§4.3 hard check). The ingest job only logs a WARN for a missing weekday file; this gate stops the pipeline. In the DAG, `sense_landing_files` already stops earlier when the file never arrives (no audit row then). A weekday holiday in the holdout would need an allow-list in both places. | Fail `dq_bronze_gate` |
| Bronze | all tables with `_corrupt_record` (all except `clients`, `timesheets`) | `corrupt_records` | `WARN` | `_corrupt_record IS NOT NULL` count = 0 (malformed source rows kept in Bronze; "zero silent data loss") | Log; Silver quarantines them with `malformed_record` |
| Bronze | `clients`, `projects`, `survey_questions` | `non_empty_partition` | `ERROR` | Snapshot has > 0 rows | Fail `dq_bronze_gate` |
| Bronze | all 10 tables (`employee_surveys` gets no `non_empty_partition`) | `row_count` | `INFO` | Always `PASS`; `total_count` = rows in the batch (feeds dashboard view 4) | Log only |
| Silver | `silver_clients` | `not_null_client_id`, `unique_client_id`, `row_reconciliation`, `expected_schema` | `ERROR` | `client_id` non-null and unique; Bronze rows = Silver + quarantine; schema = `SILVER_CLIENTS_SCHEMA` | Fail task before Silver is written |
| Silver | `silver_clients` | `quarantine_ratio` | `WARN` | Share of quarantined rows ≤ 8% | Log |
| Silver | `silver_clients` | quarantine routing | – | `missing_client_id`, `missing_client_name`, `invalid_client_tier`, `duplicate_client_id` | Row goes to `silver_quarantine/clients` with `dq_reasons` |
| Silver | `silver_crm_events` | `not_null_event_id`, `not_null_client_id`, `not_null_client_name`, `unique_event_id` | `ERROR` | Keys are non-null and unique, and every event has its client, in the cleansed batch | Fail task before Silver is written |
| Silver | `silver_crm_events`, `silver_projects` | `expected_schema` | `ERROR` | Column names and types equal `SILVER_CRM_EVENTS_SCHEMA` / `SILVER_PROJECTS_SCHEMA` | Fail task before Silver is written |
| Silver | `silver_projects` | `not_null_project_id`, `unique_project_id` | `ERROR` | Key is non-null and unique | Fail task before Silver is written |
| Silver | `silver_crm_events`, `silver_projects` | `row_reconciliation` | `ERROR` | Bronze rows = Silver rows + quarantined rows | Fail task before Silver is written |
| Silver | `silver_crm_events`, `silver_projects` | `quarantine_ratio` | `WARN` | More than 8% of the batch quarantined (§4.3) | Log |
| Silver | `silver_crm_events` | `unknown_client_id` | `WARN` | Count of events whose `client_id` is not in `silver_clients` (orphan check) | Log; row goes to quarantine |
| Silver | `silver_crm_events` | `payload_field_types` | `WARN` | Count of Silver rows with a numeric payload value that could not be typed | Log; value is NULL, row stays in Silver |
| Silver | `silver_crm_events` | `payload_required_fields` | `WARN` | Count of Silver rows missing a payload field of their own `event_type` | Log; row stays in Silver |
| Silver | `silver_crm_events` | quarantine routing | – | `malformed_record`, `missing_event_id`, `missing_client_id`, `invalid_timestamp`, `invalid_event_type`, `invalid_payload`, `unknown_client_id`, `duplicate_event_id` | Row goes to `silver_quarantine/crm_events` with `dq_reasons` |
| Silver | `silver_projects` | quarantine routing | – | `malformed_record`, `missing_project_id`, `missing_client_id`, `unknown_client_id`, `invalid_budget` (missing or ≤ 0), `invalid_status`, `duplicate_project_id` | Row goes to `silver_quarantine/projects` with `dq_reasons` |
| Silver | `silver_employees_scd2` | `expected_schema` | `ERROR` | Column names and types equal `SILVER_EMPLOYEES_SCD2_SCHEMA` | Fail task; table not overwritten |
| Silver | `silver_employees_scd2` | `row_reconciliation` | `ERROR` | All Bronze `employees` rows (every date, since the history is rebuilt from all of them) = valid snapshots + quarantined rows | Fail task; table not overwritten |
| Silver | `silver_employees_scd2` | `not_null_emp_id` | `ERROR` | `emp_id IS NOT NULL` | Fail task; table not overwritten |
| Silver | `silver_employees_scd2` | `unique_emp_id_valid_from` | `ERROR` | `(emp_id, valid_from)` unique, no NULL key parts | Fail task; table not overwritten |
| Silver | `silver_employees_scd2` | `scd2_no_overlaps` | `ERROR` | Per `emp_id`: `valid_from <= valid_to` and next `valid_from > valid_to` | Fail task; table not overwritten |
| Silver | `silver_employees_scd2` | `scd2_single_current` | `ERROR` | Exactly one `is_current = true` per `emp_id`, and `is_current` ⇔ `valid_to = 9999-12-31` | Fail task; table not overwritten |
| Silver | `silver_employees_scd2` | `row_count` | `INFO` | Versions in the table | Log only |
| Silver | `silver_employees_scd2` | `quarantine_ratio` | `WARN` | Quarantined snapshot rows in the batch > 8% | Log; rows in `silver_quarantine/employees` |
| Silver | `silver_employees_scd2` | `untracked_attribute_changed` | `WARN` | Valid snapshots in the batch where an untracked attribute (§3) changed vs. the employee's previous valid snapshot while no tracked attribute did > 0 | Log (the history keeps the old value) |
| Silver | `silver_timesheets` | `row_reconciliation` | `ERROR` | Rows out of dedup + validation = Bronze rows in the batch (no join multiplied or lost rows) | Fail task; partition not replaced |
| Silver | `silver_timesheets` | `expected_schema`, `not_null_ts_id`, `unique_ts_id` | `ERROR` | Schema = `SILVER_TIMESHEETS_SCHEMA`; `ts_id` not NULL and unique in the batch (guards against regressions in the dedup logic) | Fail task; partition not replaced |
| Silver | `silver_timesheets` | `row_count` | `INFO` | Valid rows in the batch | Log only |
| Silver | `silver_timesheets` | `cross_batch_duplicate_ts_id` | `WARN` | Valid `ts_id`s already in another Silver batch > 0 | Log (per-batch dedup assumption broken) |
| Silver | `silver_timesheets` | `quarantine_ratio` | `WARN` | All quarantined rows (rule violations + duplicate copies) ÷ Bronze rows in the batch > 8% | Log; rows in `silver_quarantine/timesheets` with `dq_reasons`: `missing_project_id`, `non_positive_hours`, `hours_exceed_24`, `post_termination_entry`, `unknown_emp_id`, `unknown_project_id`, `missing_*` |
| Silver | `silver_timesheets` | `duplicate_rate` | `WARN` | Extra `ts_id` copies ÷ raw rows > 5% | Log; copies in quarantine as `duplicate_ts_id` |
| Silver | `silver_timesheets` | `zombie_timesheets` | `WARN` | Any kept entry with `work_date >=` the employee's earliest `termination_date` in `silver_employees_scd2` (not only the version valid on `work_date`, so a quarantined or backdated termination snapshot is still caught; assumes no rehires) | Log; rows quarantined as `post_termination_entry` |
| Silver | `silver_timesheets` | `unknown_emp_id`, `unknown_project_id` | `WARN` | Entries (duplicate copies left out) with no employee version covering `work_date` / a `project_id` not in `silver_projects` > 0, same idea as CRM's `unknown_client_id` and invoices' `orphan_project_id` | Log; rows quarantined with the same reason |
| Silver | `silver_survey_responses` | `row_reconciliation`, `expected_schema`, `not_null_survey_id`, `unique_survey_id` | `ERROR` | Every Bronze row comes out once; schema = `SILVER_SURVEY_RESPONSES_SCHEMA`; `survey_id` not NULL, unique | Fail task; partitions not replaced |
| Silver | `silver_survey_answers` | `row_reconciliation`, `expected_schema`, `unique_survey_id_question_id` | `ERROR` | Answers in the kept responses = Silver + quarantine answers; schema = `SILVER_SURVEY_ANSWERS_SCHEMA`; `(survey_id, question_id)` unique | Fail task; partitions not replaced |
| Silver | `silver_survey_answers` | `question_catalog_valid` | `ERROR` | `bronze/survey_questions` non-empty, unique non-NULL `question_id`, non-NULL `dimension`, integer `scale_min <= scale_max` | Fail task; nothing published (a broken catalog would quarantine or mis-validate every answer) |
| Silver | `silver_survey_responses`, `silver_survey_answers` | `row_count` | `INFO` | Valid rows in the batch | Log only |
| Silver | `silver_survey_responses` | `duplicate_rate` | `WARN` | Extra `survey_id` copies ÷ raw rows > 5% | Log; copies quarantined as `duplicate_survey_id` |
| Silver | `silver_survey_responses` | `quarantine_ratio` | `WARN` | All quarantined rows (rule violations + duplicate copies) ÷ Bronze rows in the batch > 8%. Reasons: `enps_score_out_of_range`, `invalid_enps_score`, `invalid_answers`, `invalid_survey_id`, `invalid_survey_date`, `survey_id_emp_mismatch`, `unknown_emp_id`, `invalid_submitted_at`, `missing_*`, `malformed_record` | Log; rows in `silver_quarantine/survey_responses` |
| Silver | `silver_survey_answers` | `quarantine_ratio` | `WARN` | Quarantined answers ÷ all answers of the kept response copies > 8%. Reasons: `score_out_of_range` (outside `[scale_min, scale_max]`), `invalid_numeric_score`, `unknown_question_id`, `dimension_mismatch`, `duplicate_question_in_response`, `invalid_parent_survey_id`, `invalid_parent_response` (parent quarantined for anything other than its eNPS value) | Log; rows in `silver_quarantine/survey_answers` |
| Silver | `silver_survey_responses` | `answer_count_matches_catalog` | `WARN` | Valid responses whose `answer_count` ≠ number of catalog questions > 0 | Log only (the response is still usable) |
| Silver | `silver_survey_responses` | `cross_batch_duplicate_survey_id` | `WARN` | Valid `survey_id`s already in another Silver batch > 0 | Log (per-batch dedup assumption broken; would double-count in Gold) |
| Silver | `silver_survey_responses` | `one_response_per_emp_per_wave` | `WARN` | Employees in this batch with more than one valid response in the same wave (all batches) > 0 | Log (Gold uses only the latest, §2.3) |
| Silver | `silver_survey_responses` | `unknown_emp_id` | `WARN` | Responses (duplicate copies left out) whose employee has no `silver_employees_scd2` version covering the survey date > 0, same rule as `silver_timesheets` | Log; response quarantined with the same reason, its answers as `invalid_parent_response` |
| Silver | `silver_survey_responses` | `survey_date_matches_batch` | `WARN` | Responses (duplicate copies left out) whose `survey_id` date differs from `_batch_date` > 0 | Log; not a reason to quarantine, `survey_date` comes from the `survey_id` |
| Silver | `silver_survey_responses` | `post_termination_survey` | `WARN` | Responses (duplicate copies left out) dated on or after the employee's earliest `termination_date` > 0 | Log; not a reason to quarantine (timesheets quarantine this, because hours cost money) |
| Silver | `silver_survey_answers` | `missing_written_comments` | `WARN` | Blank / NULL `written_answer` ÷ answers > 5% (blank is valid: `has_written_comment = false`) | Log only |
| Silver | `silver_survey_responses` | `enps_matches_q01` | `WARN` | Responses whose `enps_score` ≠ their Q01 `numeric_score` > 0 (eNPS uses `enps_score`) | Log only |
| Silver | `silver_survey_responses` | `survey_wave_contiguous` | `WARN` | Days missing inside a wave's `[first, last]` `survey_date` (wave taken from `survey_id`) > 0 | Log only |
| Silver | `silver_fx_rates_daily`, `silver_expenses`, `silver_invoices` | `row_count` | `INFO` | Always `PASS`; `total_count` = rows written for the batch (valid expenses or invoices; one FX row per pair seen so far, 6 when `expected_pairs` passes) | Log only |
| Silver | `silver_fx_rates_daily`, `silver_expenses`, `silver_invoices` | `expected_schema`, `row_reconciliation` | `ERROR` | Output columns and types as documented; Bronze batch rows = usable rows + quarantined rows | Fail task before Silver is written |
| Silver | `silver_fx_rates_daily` | `not_null_rate`, `unique_date_pair`, `expected_pairs` | `ERROR` | Every one of the 6 ordered pairs of EUR/USD/CZK has a rate on the batch date; one row per (`calendar_date`, pair) | Fail task before Silver is written |
| Silver | `silver_fx_rates_daily` | `fx_bad_rates` | `WARN` | Quarantined FX rows in the batch = 0 (a quarantined rate means that pair falls back to an older rate) | Log; row goes to quarantine |
| Silver | `silver_fx_rates_daily` | `missing_weekday_rate` | `WARN` | On a weekday, no pair is forward-filled (catches a missing pair or a holiday the Bronze gate lets through) | Log |
| Silver | `silver_expenses` | `not_null_exp_id`, `unique_exp_id`, `zero_null_amount_eur` | `ERROR` | Key non-null and unique; every row has an EUR amount that is not NULL or NaN (no FX rate for its date and currency fails here) | Fail task before Silver is written |
| Silver | `silver_expenses`, `silver_invoices` | `duplicate_rate` | `WARN` | Extra copies of the key > 15% of the batch (expenses have 4.0–14.9% a day by design); they also count in `quarantine_ratio` | Log; copies go to quarantine |
| Silver | `silver_expenses` | `cross_batch_duplicate_exp_id` | `WARN` | Valid `exp_id`s already in another Silver batch > 0 (dedup is per batch) | Log |
| Silver | `silver_invoices` | `cross_batch_duplicate_inv_id` | `WARN` | Valid `inv_id`s already in another Silver batch > 0 (dedup is per batch) | Log |
| Silver | `silver_invoices` | `not_null_inv_id`, `unique_inv_id`, `zero_null_amount_eur`, `zero_null_net_amount_eur` | `ERROR` | Key non-null and unique; every row has an EUR amount. `amount_eur` and `net_amount_eur` are both signed (credit notes negative), so `SUM(amount_eur)` is net revenue (SANITY_CHECKS §3); `net_amount_eur` keeps the assignment's name | Fail task before Silver is written |
| Silver | `silver_invoices` | `orphan_project_id` | `WARN` | Count of invoices whose `project_id` is not in `silver_projects` (`left_anti`), same rule as CRM's `unknown_client_id` | Log; row goes to quarantine |
| Silver | `silver_fx_rates_daily`, `silver_expenses`, `silver_invoices` | `quarantine_ratio` | `WARN` | More than 8% of the batch quarantined (§4.3), duplicate copies included as for every table; expenses WARN most days because of their ~9% duplicates | Log |
| Silver | `silver_fx_rates_daily` | quarantine routing | – | `malformed_record`, `invalid_date`, `invalid_rate` (missing, non-numeric, NaN, infinite or ≤ 0), `duplicate_fx_rate` | Row goes to `silver_quarantine/fx_rates` with `dq_reasons` |
| Silver | `silver_expenses` | quarantine routing | – | `malformed_record`, `missing_exp_id`, `missing_department`, `invalid_category` (not one of the 7 assignment categories), `invalid_amount` (non-numeric, NaN or infinite), `invalid_currency`, `invalid_date` (not `YYYY-MM-DD`), `duplicate_exp_id` | Row goes to `silver_quarantine/expenses` with `dq_reasons` |
| Silver | `silver_invoices` | quarantine routing | – | `malformed_record`, `missing_inv_id`, `invalid_amount`, `invalid_currency`, `invalid_date` (`issued_at` / `paid_at` neither ISO nor `DD.MM.YYYY`), `orphan_project_id`, `duplicate_inv_id`. Credit notes and NULL `paid_at` stay valid | Row goes to `silver_quarantine/invoices` with `dq_reasons` |
| Gold | `gold_department_finance` | `expected_schema`, `not_null_department`, `not_null_category`, `not_null_year_month`, `not_null_total_expense_eur`, `unique_grain`, `expense_reconciliation` | `ERROR` | Columns and types as documented; grain keys and totals non-null; one row per (`department`, `category`, `year_month`); `SUM(expense_count)` = `silver_expenses` rows | Fail task before Gold is written |
| Gold | `gold_department_finance` | `pit_join_no_version`, `pit_join_overlapping_versions`, `hours_reconciliation`, `hours_without_capacity` | `ERROR` | Every Silver timesheet row matches exactly one SCD2 version on `work_date`; department billable hours add up to `SUM(silver_timesheets.hours)`; every timesheet up to the last day of HR data falls on a day its employee counts as available in that department (catches capacity cut too early, inside a month or before a later one; timesheets with no version or a future `work_date` are left to their own checks) | Fail task before Gold is written |
| Gold | `gold_department_finance` | `hr_months_without_expenses`, `utilization_above_100` | `WARN` | Department-months with HR data but no expense row (their HR metrics are not in the mart, whose grain comes from expenses); rows with `billable_utilization_pct` > 100 | Log |
| Gold | `gold_project_profitability`, `gold_department_finance` | `input_not_empty_<input>` (`invoices`, `timesheets`, `employees`, `projects`; `expenses` for department finance) | `ERROR` | Each Silver input has rows; otherwise every other check would pass on empty data and the mart would be overwritten with 0 rows | Fail task before Gold is written |
| Gold | `gold_project_profitability` | `expected_schema`, `unique_project_id_year_month`, `not_null_net_revenue_eur`, `not_null_billable_hours`, `not_null_labor_cost_eur`, `not_null_gross_margin_eur` | `ERROR` | Columns and types as documented; one row per (`project_id`, `year_month`); metrics non-null | Fail task before either mart is written |
| Gold | `gold_project_profitability` | `revenue_reconciliation`, `hours_reconciliation` | `ERROR` | Per project, net revenue = `SUM(silver_invoices.amount_eur)` and billable hours = `SUM(silver_timesheets.hours)`, to 0.01 | Fail task before either mart is written |
| Gold | `gold_project_profitability` | `pit_join_no_version`, `pit_join_overlapping_versions` | `ERROR` | Every Silver timesheet row gets exactly one rate (no labour cost silently missing or counted twice) | Fail task before either mart is written |
| Gold | `gold_project_profitability` | `metric_signs` | `ERROR` | `credit_notes_eur` ≤ 0; invoiced revenue, hours and labour cost ≥ 0 | Fail task before either mart is written |
| Gold | `gold_project_profitability` | `duplicate_ts_id` | `WARN` | `ts_id`s in more than one Silver batch (Silver dedups per batch; each copy is costed, as in Silver) | Log |
| Gold | `gold_project_profitability_summary` | `expected_schema`, `unique_project_id`, `summary_reconciliation` | `ERROR` | One row per project; per project, net revenue = `SUM(silver_invoices.amount_eur)` and hours = `SUM(silver_timesheets.hours)`, to 0.01 | Fail task before either mart is written |
| Gold | `gold_project_profitability_summary` | `budget_overrun` | `WARN` | Projects whose total labour cost is over 100% of `budget_eur` (a business signal, not a data error) | Log |
| Gold | all four HR marts | `input_not_empty_<input>` (`responses`, `employees`; also `answers` and `timesheets` where they are used) | `ERROR` | Each Silver input has rows. Otherwise every other check passes on 0 rows and the mart is overwritten with nothing | Fail task; table not overwritten |
| Gold | `gold_hr_attrition`, `gold_employee_churn_features` | `output_not_empty` | `ERROR` | The mart has rows | Fail task; table not overwritten |
| Gold | `gold_hr_enps_analytics` | `expected_schema`, `not_null_survey_wave`, `unique_department_seniority_level_work_mode_survey_wave` | `ERROR` | Schema; cell key not NULL and unique | Fail task; table not overwritten |
| Gold | `gold_hr_enps_analytics` | `respondent_reconciliation` | `ERROR` | Σ `respondent_count` = employee-waves with a valid response (each needs an SCD2 version on its `survey_date`) | Fail task |
| Gold | `gold_hr_enps_analytics` | `driver_answer_reconciliation` | `ERROR` | Σ `n_q02..n_q10` = valid Q02–Q10 answers of the surveys used (each needs an SCD2 version on its date) | Fail task |
| Gold | `gold_hr_enps_analytics` | `one_response_per_emp_per_wave` | `WARN` | Employees with two surveys in one wave (or one survey in two batches) > 0. Only the latest is used (§2.3) | Log |
| Gold | `gold_employee_churn_features` | `expected_schema`, `not_null_emp_id`, `unique_emp_id_snapshot_wave` (eval table: `unique_emp_id_cutoff_date`) | `ERROR` | Schema; one row per employee and snapshot | Fail task; partition not replaced |
| Gold | `gold_employee_churn_features` | `population_reconciliation` | `ERROR` | Rows = employees active on the as-of date | Fail task |
| Gold | `gold_employee_churn_features` | `no_feature_leakage` | `ERROR` | Recomputed from Silver for each row: no more hours than were worked and delivered by the as-of date, and an eNPS score only if it was given and delivered by then. The other features are covered by the tests: data dated or delivered after the cut-off changes no feature (`test_churn_features_ignore_data_after_cutoff`, `test_late_arriving_timesheet_is_not_a_feature`, `test_late_arriving_survey_uses_its_survey_date`) | Fail task |
| Gold | `gold_employee_churn_features` | `compa_ratio_not_null` | `WARN` | Rows without a `compa_ratio` > 0 | Log |
| Gold | `gold_hr_attrition` | `expected_schema`, `unique_department_work_mode_compa_ratio_bucket_survey_wave`, `compa_bucket_not_null`, `attrition_rate_in_range` | `ERROR` | Schema; cell key unique; every employee bucketed (a NULL `compa_ratio` would drop out of the breakdown, so ERROR here, WARN in the churn table where the row still exists); rates within [0, 1] | Fail task |
| Gold | `gold_survey_comments` | `expected_schema`, `not_null_comment_text`, `unique_comment_id`, `comment_reconciliation` | `ERROR` | Schema; text present; one row per comment; every Silver comment reaches Gold | Fail task |
| Gold | `gold_employee_churn_features_wave_<n>` | same checks as `gold_employee_churn_features` | – | Audit name of a churn run for a later wave (`--cutoff-wave n`). The audit writer replaces all rows of a table and batch date, so under one name it would delete the results of wave 1 | A failed `ERROR` check fails the manual job; `dq_gold_gate` ignores it |
| Gold | `gold_employee_churn_features_wave_<n>_cutoff_<date>` | same checks as `gold_employee_churn_features` | – | Audit name of a snapshot in `gold_employee_churn_features_eval` | A failed `ERROR` check fails the manual job; `dq_gold_gate` ignores it |
| Gold | all four HR marts and `gold_client_engagement` | `row_count` | `INFO` | Rows written | Log only |
| Gold | `gold_client_engagement` | `expected_schema`, `input_not_empty`, `not_null_client_id`, `not_null_client_tier`, `not_null_event_type`, `not_null_event_date`, `not_null_event_count`, `unique_grain`, `event_reconciliation` | `ERROR` | Columns and types as documented; `silver_crm_events` has rows; grain keys and `event_count` non-null; one row per grain; `SUM(event_count)` = `silver_crm_events` rows | Fail task before Gold is written |

---

## 7. Orchestration & Reporting Layer Design

### 7.1 Airflow DAG `medallion_daily_pipeline` (owner: Hnin)

```text
sense_landing_files
  → bronze_ingest     clients · reference · hr · finance · crm_surveys
  → dq_bronze_gate
  → silver_transform  clients → projects, crm_events
                      projects + employees_scd2 → timesheets
                      projects + fx_rates → invoices_expenses
                      employees_scd2 → surveys
  → dq_silver_gate
  → gold_marts        project_profitability · department_finance · client_engagement · hr_enps_analytics ·
                      employee_churn_features · hr_attrition · survey_comments
  → dq_gold_gate → refresh_reporting_layer
```

| Topic | Choice |
| :--- | :--- |
| Schedule | `@daily`, `catchup=False`. Every job gets the logical date `{{ ds }}` as `--batch-date`. The data is historical, so the DAG stays paused and dates are run with `airflow dags backfill`, long ranges with `run_backfill.py` (runbook §4) |
| Landing check | Waits up to 10 minutes (checks every 60 s, without keeping a worker slot) for the full-load files and that date's daily files. `fx_rates` on weekdays only; surveys are never waited for because they only come on wave days |
| Concurrency | One DAG run and one task at a time. `silver_employees_scd2` and the Gold marts are rebuilt from all dates, all Silver and Gold jobs write to `dq_audit_results`, and Delta on a shared local folder has no protection against two writers. Spark still works in parallel inside each job. The graph is parallel too: with object storage and a lock provider, raise `max_active_tasks` and limit each job with `--conf spark.cores.max=1 --conf spark.executor.memory=512m`, so that the first job does not take all cores. With one job at a time these limits would only make it slower |
| Retries | 1 retry after 2 minutes (a failed check fails again on the same data; landing check: none), 30-minute timeout per task, and a failure callback that logs DAG, task, date, run and error. A job replaces its own date or rebuilds its whole table, so a retry never duplicates rows |
| Gates | Bronze: `dq_bronze_gate.py` runs the checks itself. Silver and Gold: the jobs check their own output and fail on an `ERROR` before publishing; `dq_layer_gate.py` then reads `dq_audit_results` for the date and stops the run if an expected table has no results from this run, a required check is missing, `silver_clients` or `silver_projects` is empty, or any `ERROR` check failed (except in manual churn runs for later waves). `WARN` never stops the run |
| Failed date | `airflow dags backfill` stops after a failed date (with one run at a time; unless `--continue-on-failures`). In addition `dq_silver_gate` has `depends_on_past`: a date's Gold only runs once the previous Airflow run passed its Silver gate, because Gold is rebuilt from all of Silver and a missing date would fail no check. It does not see dates loaded outside Airflow, and after a failed re-run of an old date the next new date only checks the date before it (runbook §4) |
| Before the first wave | Jan 1–8 has no survey table, so the gates do not expect the survey tables and HR marts on those days, also when one is re-run later. `gold_employee_churn_features` needs wave 1, so run the holdout on top of the 200 days, not in an empty lakehouse |
| New Gold mart | Wire its task and add the table to `EXPECTED_TABLES` in `spark_jobs/common/dq_layer_gate.py` |

### 7.2 Reporting

The dashboard is a Streamlit app (`reporting/app.py`) with a start page and four views, one file each in
`reporting/views/`. It reads only Gold tables and `dq_audit_results`.

- **Reading Delta:** `reporting/db.py` opens an in-memory DuckDB connection for each query and reads the tables with
  `delta_scan(...)`. Each query sees the last complete Delta commit, also while a job is writing. The audit table is
  written in two commits, so the checks of one table can be missing on view 4 for a moment. Filter values are passed as query parameters. The container mounts the lakehouse read-only.
- **Refresh:** `refresh_reporting_layer` does nothing, because there is no copy to refresh. A view shows new data on the
  next click; views 2 and 4 keep their tables for up to 60 seconds.
- **Errors:** a missing table gives a "Not built yet" message, and an error in one view does not affect the other tabs.

| View | Main KPIs and their definition |
| :--- | :--- |
| 1. Finance & Project Profitability | Net revenue = invoices + credit notes (negative amounts), in EUR. Labour cost = hours × the hourly rate valid on the work date. Gross margin = net revenue − labour cost. Budget burn = labour cost of the selected months ÷ project budget. Billable utilization = billable hours ÷ available hours |
| 2. HR, Attrition & eNPS Pulse | eNPS = % promoters − % detractors. Attrition = leavers within 90 days of the first survey day ÷ headcount on that day. Driver scores Q02–Q10 on a scale from 1 to 5 (§2.3) |
| 3. CRM Client Engagement | Events per client tier and type. `VIP_CORP_001` share = its events ÷ all events of the selected dates and tiers. Critical tickets = support tickets with severity `critical`. API latency: mean over `api_call` events weighted by the number of calls; p95 for one client only (percentiles of clients cannot be combined). Rate limited = calls refused with HTTP 429. Open pipeline ARR = yearly revenue change of renewals not yet `closed_won`, each at its latest event |
| 4. Pipeline & Data Quality Health | Quarantine rate = quarantined rows (with duplicates) ÷ rows read by Silver, daily sources only. Checks passed = `PASS` ÷ all checks without the `INFO` row counts. Run history per table and day |
