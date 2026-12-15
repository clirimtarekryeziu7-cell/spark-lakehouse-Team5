# QA Verification Log

> Evidence log, not a rulebook. DQ rules live in [`architecture.md` §6](./architecture.md), procedures in
> [`runbook.md`](./runbook.md), expected counts in [`SANITY_CHECKS.md`](./SANITY_CHECKS.md).
> Each domain owner fills their own section.

---

## 0. Requirement → Owner

| Area | Requirement | Owner | Status |
| :--- | :--- | :--- | :--- |
| Bronze | Ingest all 10 datasets, metadata cols, idempotent | Hnin | Done — verified on 14-day slice |
| HR | `silver_employees_scd2`, `silver_timesheets` (+ quarantine) | Hnin | Done — verified on 14-day slice and 200 days (§7) |
| eNPS | `silver_survey_responses`, `silver_survey_answers` (+ quarantine) | Hnin | Done — verified on the 14-day slice and all 16 survey days (§3) |
| Finance | `silver_fx_rates_daily`, `silver_invoices`, `silver_expenses` (+ quarantine), `gold_department_finance` | Cli | Silver done — 14-day slice matches SANITY_CHECKS; Gold verified on 14-day slice in Docker (§4.3); 200 days: all gates passed (§7) |
| CRM | `silver_clients`, `silver_projects`, `silver_crm_events` + skew evidence | Li | Done — verified on 14-day slice and 200 days |
| Gold | `gold_hr_enps_analytics`, `gold_employee_churn_features` (+ `gold_hr_attrition`, `gold_survey_comments`) | Hnin | Done — verified on 14-day slice; attrition and churn labels checked on 200 days (§7) |
| Gold | `gold_project_profitability` (+ `_summary`) | Cli | Done — verified on 14-day slice in Docker (§4.3); 200 days: all gates passed, 395 of 800 projects over budget (§7) |
| Gold | `gold_department_finance` | Cli | Done — incl. headcount & utilization, verified on 14-day slice in Docker (§4.3); 200 days: all gates passed, expenses Gold = Silver (§7) |
| Gold | `gold_client_engagement` | Li | Done — verified on 14-day slice and 200 days (§6.3) |
| DQ | DQ gate tasks (`dq_bronze_gate`, `dq_silver_gate`, `dq_gold_gate`) wiring | Hnin | Done — §6.2 |
| Orchestration | DAG wiring, backfill idempotency | Hnin | All jobs wired; verified on Jan 8–10, before `gold_project_profitability` and `gold_client_engagement` were added (§6.2); backfill runner checked on Jan 1–12 (§6.4); 200 days with the runner, all gates passed (§6.4, §7); Jul 19 run again with Airflow on a copy of the 200 days, all 25 tasks passed and the §7 checks still pass (§6.2) |
| Reporting | View 2 (HR, Attrition & eNPS) | Hnin | Done — checked on the 14-day slice and 200 days (§7) |
| Reporting | View 4 (Pipeline & Data Quality) | Hnin | Done — checked on the 14-day audit table; loads on the 200 days (§7) |
| Reporting | View 1 (Finance & Project Profitability) | Cli | Built; smoke-tested (`tests/test_reporting_finance.py`) and checked on the 14-day real data |
| Reporting | View 3 (CRM Client Engagement) | Li | Done — tested (`tests/test_reporting_crm.py`) and checked on the 14-day data |
| Docs | `architecture.md` §1 diagram, §2, §6 & §7, README | Hnin | Written; all template TODOs filled |
| Bonus | Churn model (ROC-AUC + feature importance) | Hnin | Done — test ROC-AUC 0.82–0.84 for the three supervised models on a later period of the 200 days (intervals overlap, §6.1) |

---

## 1. Bronze Ingestion (Hnin)

### 1.1 Test matrix

| Test (`tests/test_bronze_ingestion.py`) | Covers |
| :--- | :--- |
| `test_all_tables_get_metadata_and_counts` | All 10 tables land; `_batch_date` / `_ingested_at` / `_source_file` present and non-null; returned counts |
| `test_rerun_same_date_is_idempotent_and_other_dates_untouched` | Re-running a date keeps every table's count identical; other dates' partitions survive |
| `test_rerun_replaces_partition_when_landing_changes` | Changed landing file replaces (not appends to) its partition |
| `test_weekend_fx_and_non_wave_surveys_are_skipped` | Missing weekend `fx_rates` / non-wave `employee_surveys` → 0 rows, no error |
| `test_missing_required_file_raises` | Missing mandatory file (`invoices`) fails the job |
| `test_raw_values_are_preserved` | EU date string, negative amount, NULL `paid_at`, raw `payload` / `answers` JSON, out-of-range `enps_score`, Parquet native types |
| `test_malformed_json_and_csv_rows_are_kept` | Broken JSONL line and over-long CSV row land in `_corrupt_record`, nothing dropped |
| `test_invalid_batch_date_is_rejected` | Non-ISO / injected `batch_date` raises before any read or SQL |
| `test_bronze_dq_gate_passes_weekend_and_fails_missing` | Gate passes on a weekend with no fx; fails on a weekday with missing tables; `row_count` audit rows written |
| `test_check_non_empty_partition_weekend_rule` | PASS / FAIL / WARN semantics of `check_non_empty_partition` |
| `test_vanished_optional_file_keeps_existing_bronze_partition` | A disappeared optional landing file keeps existing Bronze rows and logs a WARN |
| `test_weekday_fx_gap_warns_and_gate_fails` | Missing weekday `fx_rates` logs a WARN in ingest and fails the Bronze gate (ERROR) |
| `test_weekend_skip_logs_no_warning` | A normal weekend / non-wave skip logs no WARN |
| `test_corrupt_records_check_warns_without_failing_gate` | `corrupt_records` WARN counts malformed rows per table; gate still passes; tables without the column are skipped |

### 1.2 14-day reconciliation (`2026-01-01` – `2026-01-14`)

Run 2026-11-29 into an isolated root: `spark-submit spark_jobs/bronze/run_bronze_range.py --start-date 2026-01-01
--end-date 2026-01-14 --lakehouse-root /opt/workspace/lakehouse/_verify14` (local[2] in `spark-master`).
"Landing (direct)" = rows counted straight from the raw files, independent of the Bronze code (done for the three
tables whose figures changed in SANITY_CHECKS v0.3.1). Expected values are from the **revalidated SANITY_CHECKS
(upstream v0.3.1, merged into our `main` 2026-12-02)**.

| Table | Expected (SANITY_CHECKS §1.A) | Landing (direct) | Bronze | Partitions | `_corrupt_record` | Result |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| `clients` | 300 | | 300 | 1 snapshot | – | ✅ |
| `projects` | 800 | | 800 | 1 snapshot | 0 | ✅ |
| `survey_questions` | 10 | | 10 | 1 snapshot | 0 | ✅ |
| `employees` | 16,800 | | 16,800 | 14 | 0 | ✅ |
| `timesheets` | 36,368 | 36,368 | 36,368 | 14 | – | ✅ |
| `fx_rates` | 60 / 10 partitions | | 60 | 10 (weekends skipped) | 0 | ✅ |
| `invoices` | 4,445 | | 4,445 | 14 | 0 | ✅ |
| `expenses` | 7,191 | 7,191 | 7,191 | 14 | 0 | ✅ |
| `crm_events` | 42,507 | | 42,507 | 14 | 0 | ✅ |
| `employee_surveys` | 787 | 787 | 787 | 6 (Jan 9–14) | 0 | ✅ |

Bronze DQ gate: 266 `dq_audit_results` rows for the 14 days, **0 not PASS** (incl. weekend `fx_rates`). *Measured before
the `corrupt_records` check was added.*

**Clean load into the real `lakehouse/bronze` (2026-11-29, after the `corrupt_records` check):** same row counts
as the table above, 0 `_corrupt_record` rows, and **370 Bronze audit rows, all PASS**: `row_count` 140,
`non_empty_partition` 126, `corrupt_records` 104. That is 26 checks/day for Jan 1–8 and 27/day for Jan 9–14:
before the first survey wave the `employee_surveys` table doesn't exist yet, so it gets no `corrupt_records` check.

**History — resolved SANITY_CHECKS discrepancy.** The first version of SANITY_CHECKS listed lower raw figures for
`timesheets` (34,675), `expenses` (6,894) and `employee_surveys` (760), and about half the injected anomalies. Our
Bronze matched the delivered files exactly, so we flagged it as a doc issue. The prof revalidated the doc against
the R2 dataset (upstream v0.3.1, "revalidate 14-day and 200-day sanity checks"); every figure we measured now
matches it:

| Dataset | Raw / distinct / extra copies (doc v0.3.1 = ours) | Raw anomalies (doc v0.3.1 = ours) |
| :--- | :--- | :--- |
| `timesheets` (`ts_id`) | 36,368 / 33,051 / 3,317 | `project_id IS NULL` 3,674 · `hours <= 0` 1,770 · `hours > 24` 1,906 |
| `expenses` (`exp_id`) | 7,191 / 6,552 / 639 | – |
| `employee_surveys` (`survey_id`) | 787 / 746 / 41 | see §3 |
| `invoices` | 4,445 raw | EU dates in `issued_at` 441 · credit notes 455 (Finance owner verifies Silver) |

**Scope of "Done":** verified through `run_bronze_range.py` (same `run()` functions as the DAG tasks).
Runs through Airflow: §6.2.

### 1.3 Idempotency (re-run `2026-01-05`)

Re-ran the full Bronze range runner (all 10 tables + Bronze DQ gate) for `2026-01-05` on top of the 14-day load.

| Table | Rows before | Rows after re-run | Equal |
| :--- | ---: | ---: | :---: |
| `clients` | 300 | 300 | ✅ |
| `projects` | 800 | 800 | ✅ |
| `survey_questions` | 10 | 10 | ✅ |
| `employees` | 16,800 | 16,800 | ✅ |
| `timesheets` | 36,368 | 36,368 | ✅ |
| `fx_rates` | 60 | 60 | ✅ |
| `invoices` | 4,445 | 4,445 | ✅ |
| `expenses` | 7,191 | 7,191 | ✅ |
| `crm_events` | 42,507 | 42,507 | ✅ |
| `employee_surveys` | 787 | 787 | ✅ |
| `dq_audit_results` | 266 | 266 | ✅ |

### 1.4 Findings & decisions
- Text formats (CSV/JSON/JSONL) are read with all-string schemas in Bronze; typing happens in Silver. Malformed
  records are kept in `_corrupt_record`. Parquet `timesheets` keeps its native types.
- `crm_events.payload` and `employee_surveys.answers` are stored as raw JSON strings.
- Missing optional daily files (weekend `fx_rates`, non-wave `employee_surveys`) are skipped and Bronze is left
  untouched; if Bronze already holds that date (the landing file vanished), a WARN is logged and the rows are kept
  (`test_vanished_optional_file_keeps_existing_bronze_partition`). Missing mandatory files fail the job.
- Malformed JSON/CSV rows are kept in `_corrupt_record` (`test_malformed_json_and_csv_rows_are_kept`) and counted
  by the `corrupt_records` WARN check in the Bronze gate. The assignment has no explicit corrupt-data rule; this
  follows from §4.2.A "zero lossy transformations", §4.2.B "rather than silently dropped" and the rubric's "zero
  silent data loss". Silver jobs must quarantine `_corrupt_record IS NOT NULL` rows (`malformed_record`).
- Missing weekday `fx_rates`: ingest logs a WARN and continues; the Bronze gate's `non_empty_partition` (ERROR,
  §4.3 hard check) stops the pipeline. The 200-day data has 142 fx files for exactly 142 weekdays.
- **Survey waves:** the wave number is embedded in `survey_id` (`SRV-<date>-<wave>-<emp_id>`). In the 200-day data,
  every 2026-01-09..16 row is wave `1` and every 2026-02-20..27 row is wave `2`. Silver will derive `survey_wave`
  from `survey_id`, with contiguous-date clustering as a WARN cross-check.
- **SANITY_CHECKS discrepancy (resolved):** the original doc understated raw counts and anomalies for
  `timesheets`, `expenses` and `employee_surveys`; the revalidated doc (v0.3.1) matches our Bronze (see §1.2).

---

## 2. HR Silver (Hnin)

**`silver_timesheets` (14-day slice, 2026-11-29):** ran the job for each date 2026-01-01..14 on the real Bronze,
after `silver_employees_scd2`.

| Check | Result |
| :--- | :--- |
| Reconciliation | 36,368 Bronze rows = 26,711 Silver + 9,657 quarantine ✅ (no row lost) |
| Dedup | 3,317 extra copies → quarantine `duplicate_ts_id`; 33,051 distinct `ts_id` kept for validation (= SANITY_CHECKS distinct count) |
| Valid rows | **26,711** ✅, within SANITY_CHECKS' **26,709–26,711** (top of the range, since our tie-breaker prefers a usable copy). Independent cross-check: distinct `ts_id`s having at least one copy with a project and 0 < hours ≤ 24, counted straight from Bronze = **26,711** ✅. Quarantined distinct `ts_id`s: 33,051 − 26,711 = 6,340 (doc: 6,342 when keeping first). |
| Quarantine reasons | `missing_project_id` 3,674 · `non_positive_hours` 1,770 · `hours_exceed_24` 1,906 · `duplicate_ts_id` 3,317 · `post_termination_entry` / `unknown_emp_id` / `unknown_project_id` 0. `unknown_project_id` re-checked against `silver_projects` (800 projects, 0 quarantined): still 0 of 36,368 Bronze rows. The first three equal the raw anomaly counts in Bronze (§1.2) exactly, because extra copies keep their own rule reasons too. |
| Zombies | 0 (no departures in the first 14 days; logic covered by tests, real check in the 200-day backfill) |
| DQ audit | 9 checks × 14 days = 126 rows. ERROR checks (`row_reconciliation`, `expected_schema`, `not_null_ts_id`, `unique_ts_id`) all PASS. WARN: `quarantine_ratio` every day (measured as ~19% rule violations of deduplicated rows; under the team definition adopted after PR #6, all quarantined rows ÷ Bronze rows, the 14-day total is 9,657 ÷ 36,368 ≈ 27%, still > 8%), `duplicate_rate` 13 of 14 days (> 5%). Both reflect the known upstream issues, as intended. `cross_batch_duplicate_ts_id` 0 every day. `unknown_emp_id` and `unknown_project_id` WARNs were added later, in the PR #3 review, and are not in this count. |
| Re-run `2026-01-05` on real data | Silver rows, quarantine rows (incl. reasons) and audit row count (126) identical before and after ✅ |
| Tests | `tests/test_hr_silver_timesheets.py`, 8 passed (spark-master container): exact / near / invalid-vs-valid / both-invalid duplicates, every quarantine rule, zombies on and after the termination day, including when the termination-day snapshot was quarantined by SCD2, audit checks incl. row reconciliation, re-run idempotency, schema, missing SCD2 / `silver_projects` error, NaN hours |
| QA review | `lakehouse-qa-reviewer`: no blockers. Fixed: count raw rows from Bronze + ERROR `row_reconciliation`; zombie check uses the employee's earliest termination (not just the version on `work_date`); extra copies keep all their reasons; doc nits. Its claim that the cross-batch evidence was missing is covered by the 200-day dedup-scope table below. |

The tie-breaker keeps the copy with valid hours and a project first, then the **lower** hours (architecture §4).
SANITY_CHECKS' "keeping first" gives 26,709: in 2 `ts_id`s the first copy is invalid but a later one is usable.
"Prefer a usable copy" keeps those 2, which is the maximum valid count any tie-breaker can reach.

**`silver_employees_scd2` (14-day slice, 2026-11-29):** ran the job for each date 2026-01-01..14 on the real Bronze.

| Check | Result |
| :--- | :--- |
| Versions | 1,204 = 1,200 employees + 4 tracked-attribute changes (1,196 employees with 1 version, 4 with 2) |
| Independent cross-check | 4 raw change events counted straight from Bronze strings with `lag` → expects 1,204 ✅ |
| Current versions | 1,200 (one per employee) |
| Terminations | 0 in the first 14 days (raw day-14 snapshot also has 0 inactive) |
| Input reconciliation | 16,800 Bronze rows (= SANITY_CHECKS) = 16,800 valid + 0 quarantined ✅ (re-checked after the QA fixes) |
| Quarantine | 0 rows (the employee snapshots are clean; 200-day profile also found no invalid values and 0 duplicate `(emp_id, snapshot_date)`) |
| DQ audit | 98 rows (7 checks × 14 days), all PASS. `row_reconciliation` (ERROR) and `untracked_attribute_changed` (WARN) were added later, in the PR #3 review, and are not in this count |
| Tests | `tests/test_hr_silver_scd2.py`, 11 passed: versions and closed intervals, A → B → A, departure, untracked change; invalid, duplicate and malformed rows quarantined (old version stays open); duplicate pick independent of row order; failed ERROR gate leaves the published table untouched; a lost snapshot row fails `row_reconciliation`; point-in-time join; out-of-order re-run identical (all columns); schema + audit; negative `distance_km` quarantined and `untracked_attribute_changed` WARN; DQ check unit tests |
| QA review | `lakehouse-qa-reviewer`: no blockers; 3 should-fix (quarantine rebuilt with history, deterministic same-day dedup into quarantine, missing tests) and the doc nits fixed |
| PR #3 review | Fixed: negative `distance_km` quarantined; `untracked_attribute_changed` WARN added; one `table_name` per job in `dq_audit_results` (`silver_employees_scd2`, `silver_timesheets`); zombie test renamed to match the earliest-termination rule; SANITY_CHECKS v0.3.1 figures. `unknown_project_id` now checked against `silver_projects` (after PR #6). Second review: `row_reconciliation` (ERROR) added to `silver_employees_scd2`; NaN `hours` no longer also labelled `hours_exceed_24`; own WARN counts for `unknown_emp_id` / `unknown_project_id`. Open: 200-day run (§7) |

Note: because the job rebuilds from **all** Bronze snapshots, the `2026-01-01` run already shows all 1,204
versions when Bronze holds 14 days. In the daily DAG, Bronze only holds dates up to the run date, so this only
matters for re-runs, where it is the intended behaviour (re-runs never truncate history).

200-day profile of the raw employees data (for the backfill): 240,000 rows, 1,200 employees every day, 113
departures (`termination_date` always equals the first inactive snapshot date), 199 tracked changes over 197
employees, no reactivations, no untracked-attribute changes, 1,000 NULL `manager_id` (valid: no manager).

**Dedup scope (Gap 2), checked 2026-11-29 on all 200 landing days, read straight from the raw files:**

| Dataset | Rows | Distinct keys | Keys duplicated within one day | Keys duplicated across days |
| :--- | ---: | ---: | ---: | ---: |
| `timesheets` (`ts_id`) | 507,382 | 461,306 | 44,874 | **0** |
| `employee_surveys` (`survey_id`, 16 wave days) | 2,059 | 1,954 | 105 | **0** |
| `expenses` (`exp_id`) | 101,491 | 92,264 | 9,003 | **0** |

- No key appears in more than one daily batch, so **dedup within each `_batch_date` is enough**. There's no need to
  check earlier Silver partitions, and each day can be processed (and re-run) on its own.
- `timesheets`: `work_date` always equals the batch date. Of the 44,874 duplicated `ts_id` groups, 19,652 are exact
  copies and 23,057 differ in `hours` (near-duplicates), so the tie-breaker has to choose between different values.
- Holdout caveat: this is a property of the 200 delivered days. A WARN check on cross-day duplicates in Silver
  would catch it if the holdout behaves differently.

## 3. eNPS Silver (Hnin)
**`silver_survey_responses` / `silver_survey_answers` (14-day slice, last run 2026-12-13):** ran `transform_surveys.py`
for each date 2026-01-01..14 on the real Bronze, after `silver_employees_scd2` (needed since the PR #9 QA review). Jan 1–8 have no survey rows; because Bronze already held all 14 days,
those runs wrote empty partitions and audit rows. In the daily DAG, Bronze has no survey table before the first wave,
so those runs are no-ops with no audit rows.

| Check | Expected (SANITY_CHECKS §1.B) | Result |
| :--- | ---: | :--- |
| Raw submissions | 787 | 787 ✅ (Bronze = files, §1.2) |
| Distinct `survey_id` | 746 (41 duplicates) | 746 ✅ (41 duplicate copies → quarantine `duplicate_survey_id`; all exact copies) |
| Valid responses | – | **742**; 4 quarantined as `enps_score_out_of_range` (`enps_score = -1`). Independent cross-check: distinct `survey_id` with `enps_score` in 0–10 straight from Bronze = 742 ✅ |
| Response reconciliation | – | 787 Bronze = 742 Silver + 45 quarantine ✅ |
| Exploded answers | 7,460 | 7,460 = 7,422 Silver + 38 quarantine ✅ (746 × 10) |
| Out-of-range answers | 40 raw / 38 after dedup (4 on Q01) | **38** `score_out_of_range` ✅; the 4 on Q01 are the 4 responses quarantined as `enps_score_out_of_range` |
| Blank / NULL `written_answer` | 63 raw / 62 after dedup | **62** ✅: 61 on valid answers (`has_written_comment = false`) + 1 on a quarantined answer |
| `enps_score` vs Q01 | – | 0 mismatches (`enps_matches_q01` PASS) |
| eNPS categories | – | Detractor 543 · Passive 146 · Promoter 53 |
| Survey wave | Jan 9–16 = wave 1 | All 742 responses wave 1, `survey_date` Jan 9–14, contiguous (`survey_wave_contiguous` PASS) |
| DQ audit | – | 22 checks a day; all ERROR checks PASS, incl. `question_catalog_valid`. WARN only `duplicate_rate` on 3 of the 6 wave days (> 5%). Answer quarantine ratio ~0.5%, response ratio 4.5–7.7% a day (45 ÷ 787 ≈ 5.7%; all quarantined rows incl. duplicates, the team definition), missing comments ~0.8%, answer count, cross-batch id, one response per employee per wave: all PASS. `unknown_emp_id`: 0 of 746. `survey_date_matches_batch`, `post_termination_survey`: 0. Counts identical to the runs before the QA fixes. |
| Re-run of all 14 days with the PR #9 review fixes (2026-12-13) | 742 / 7,422 / 45 / 38 | Same counts ✅; `survey_date` filled on every answer and equal to `_batch_date`. The existing answers table got the new column through the one-time schema merge in `docs/architecture.md` §2 |
| Re-run `2026-01-12` on real data | – | Responses, answer and quarantine counts and audit row count identical ✅ |
| Tests | – | `tests/test_enps_silver_surveys.py`, 13 passed: exact and near duplicates (latest wins); all eNPS categories; eNPS -1, 11 and non-numeric (response quarantined, valid answers kept); broken answers JSON; malformed record; missing `survey_id`; bad `submitted_at`; `survey_id`/`emp_id` mismatch (answers quarantined as `invalid_parent_response`); out-of-range, non-integer, unknown-question, wrong-dimension and repeated answers; blank / NULL comments; 9-answer response; all ERROR checks; broken catalog fails the gate with nothing published; resubmission on another day and second response in a wave WARN; wave gap WARN; empty wave day; re-run idempotency; schemas; no-op before the first wave; unknown or not-yet-hired employee, `invalid_survey_id` and `invalid_survey_date` (response and answers quarantined); missing `silver_employees_scd2` fails with a clear message; empty question catalog fails the gate and keeps the published answers; date mismatch and survey on / after the termination date WARN and are kept; employee with two SCD2 versions; `survey_date` on every answer |
| QA review | – | `lakehouse-qa-reviewer`: no blockers. Fixed: answers of identity-invalid parents quarantined; `question_catalog_valid` ERROR; cross-batch and per-wave holdout WARNs; reconciliation from the written frames; `invalid_survey_date`; answer-count WARN; Q01 check counts a missing Q01; raw-value row hash; doc nits. Second review (PR #9): no blockers. Fixed: `unknown_emp_id` rule and WARN (same rule as timesheets); out-of-range score counts below; tests for invalid survey id/date. Teammate review (PR #9): an empty question catalog passed the gate (fixed); `survey_date` added to `silver_survey_answers`; two WARNs added (`survey_date_matches_batch`, `post_termination_survey`); both waves run through Spark (below) |

**All 16 survey days, both waves (2026-12-13):** run through Spark into a separate lakehouse with the code of the PR #9
review fixes: Bronze employees 2026-01-01..02-27, one SCD2 build, then `transform_surveys.py` for each survey day. These
are all the survey files of the 200 days. Expected values were counted from the landing files.

| Check | Expected | Result |
| :--- | ---: | :--- |
| Raw submissions / distinct `survey_id` | 2,059 / 1,954 | 2,059 / 1,954 ✅ (105 duplicate copies quarantined) |
| Valid responses | 1,943 | 1,943 ✅: wave 1 = 990 (65 Promoter · 187 Passive · 738 Detractor), wave 2 = 953 (64 · 163 · 726) |
| `enps_score_out_of_range` | 11 | 11 ✅ |
| Exploded answers | 19,540 | 19,540 ✅ = 19,431 Silver + 109 quarantine (all `score_out_of_range`) |
| Valid answers of quarantined responses | 99 | 99 ✅ (why Gold must not inner-join answers to responses) |
| `quarantine_ratio` > 8% | 2026-02-24 (9 / 112 = 8.04%) | WARN on that day only ✅; the other days are 3.8–7.7% |
| DQ audit | 22 checks × 16 days | 352 rows ✅; all ERROR checks PASS. The only other WARN is `duplicate_rate` (> 5%) on 8 days. `unknown_emp_id`, `survey_date_matches_batch`, `post_termination_survey`, cross-batch id and one response per wave: 0 |

**Decision: out-of-range `enps_score`.** The response is quarantined (it can't be categorised and would distort
eNPS), but its other 9 answers are valid and stay in `silver_survey_answers`, so driver averages keep them. Gold
computes eNPS from `silver_survey_responses` and driver averages from `silver_survey_answers`. This exception covers
only `enps_score_out_of_range` / `invalid_enps_score`: a response quarantined for anything else (emp mismatch, bad
timestamp, missing id, malformed) sends all its answers to quarantine as `invalid_parent_response`.

**Surveys after termination:** a survey dated on or after the employee's `termination_date` is kept, because a
terminated employee still has an open SCD2 version (timesheets quarantine this as `post_termination_entry`), and counted
by the `post_termination_survey` WARN. It occurs 0 times in the 200-day landing files.

**Holdout guards (QA review):** no `survey_id` spans two batches and no employee answers twice in a wave in the 200
days (reviewer checked all 2,059 raw rows). The job now WARNs if either happens (`cross_batch_duplicate_survey_id`,
`one_response_per_emp_per_wave`) and fails on a broken or empty question catalog (`question_catalog_valid` ERROR).
Out-of-range `enps_score` values over the 200 days (distinct `survey_id`, counted from the landing files): Wave 1 has 4 × `-1` and 1 × `11` (the `11` is
on Jan 16, outside the 14-day slice); Wave 2 has 3 × `-1` and 3 × `11`.

## 4. Finance (Cli)

Measured 2026-12-12 on the real 14-day landing slice (`2026-01-01` – `2026-01-14`) by running the job
logic (`split_fx_batch` / `build_fx_rates_daily`, `build_expenses`, `build_invoices`,
`build_department_finance`) day by day in local PySpark, with `projects.csv` standing in for
`silver_projects` (CRM reports 800 / 0 quarantined for it). The Docker runs with `spark-submit` follow in §4.2
and §4.3.

| Check | Expected (SANITY_CHECKS) | Result |
| :--- | ---: | :---: |
| `silver_fx_rates_daily` rows / NULL rates | 84 / 0 | 84 / 0 ✅ |
| FX rows forward-filled (4 weekend days × 6 pairs) | 24 | 24 ✅ |
| `silver_expenses` rows (distinct `exp_id`) | 6,552 | 6,552 ✅ |
| Expense duplicates quarantined (`duplicate_exp_id`) | 639 | 639 ✅ |
| `silver_invoices` rows / orphans quarantined | 4,402 / 43 | 4,402 / 43 ✅ |
| Credit notes kept / open invoices kept | 450 / 1,335 | 450 / 1,335 ✅ |
| NULL `amount_eur` or `issued_date` in Silver | 0 | 0 ✅ |
| `gold_department_finance` rows / `SUM(expense_count)` | – / 6,552 | 42 / 6,552 ✅ |

Unit tests: `tests/test_silver_fx_rates.py`, `tests/test_silver_finance.py` (one behaviour per test,
plus same-`batch_date` re-run tests and a gate test: a missing FX rate stops the job before Silver
is written).

### 4.1 200-day checks (`2026-01-01` – `2026-07-19`, all landing files)

| Check | Expected | Result |
| :--- | ---: | :---: |
| `silver_fx_rates_daily` rows over 200 days (job logic run per day) | 1,200 | 1,200 ✅ |
| NULL rates / days missing one of the 6 pairs / weekdays forward-filled | 0 / 0 / 0 | 0 / 0 / 0 ✅ |
| FX source rows (142 weekday files) / unusable rates | 852 / – | 852 / 0 |
| `exp_id` or `inv_id` appearing in more than one daily file | – | 0 / 0 (dedup per batch is enough) |
| `expense_date` / `issued_at` not equal to the batch date | – | 0 / 0 (every document has an FX row for its date) |
| Expense dates not ISO; invoice dates in a third format | – | 0 / 0 |
| Expense categories / departments seen | 7 / 6 | 7 / 6 (all valid) |
| Raw expenses → distinct `exp_id`; invoices; orphans; credit notes | 101,491; 62,480 | 101,491 → 92,264; 62,480; 648; 6,250 |

The FX rows come from the job code; the other rows are read straight from the landing files.

### 4.2 Docker run on Delta (14-day slice, measured 2026-12-12)

On the local Docker stack with the real Bronze Delta tables (`lakehouse/`), one driver inside the
`spark-master` container (`python3`, `SPARK_MASTER_URL=local[2]`) called each job's `run()` in DAG
order: `transform_clients` and `transform_projects` once, then for each day `2026-01-01` –
`2026-01-14` `transform_fx_rates` and `transform_invoices_expenses`, then a re-run of `2026-01-05`,
then `build_department_finance`.

| Check | Expected | Result |
| :--- | ---: | :---: |
| `silver_fx_rates_daily` / `silver_expenses` / `silver_invoices` rows | 84 / 6,552 / 4,402 | 84 / 6,552 / 4,402 ✅ |
| Quarantine `fx_rates` / `expenses` / `invoices` | 0 / 639 / 43 | 0 / 639 / 43 ✅ |
| Row counts after re-running `2026-01-05` | unchanged | unchanged ✅ |
| `gold_department_finance` rows | 42 | 42 ✅ |
| Finance rows in `dq_audit_results` (9 FX, 9 expenses, 11 invoices checks a day; 8 Gold, before the HR checks were added) | 414 | 414 ✅ |
| Audit status | no FAIL | no FAIL. WARN: `orphan_project_id` on 13 days (1 day had no orphan), and `quarantine_ratio` for `silver_expenses` on 10 of 14 days now that duplicates count in it (a1cca58; counted from the landing files, the run above predates that change) ✅ |

Later: all Finance jobs are wired in the DAG, after `transform_projects` (§6.2), and the 200 days ran with all gates
passed (§6.4, §7).

### 4.3 Finance Gold on real data (14-day slice, Docker, measured 2026-12-13)

On the same lakehouse as §4.2, after building HR Silver (`transform_employees_scd2.py --batch-date
2026-01-14`, then `transform_timesheets.py` for each day `2026-01-01` – `2026-01-14`), with
`spark-submit --master local[2]` in the `spark-master` container:

```bash
J=/opt/workspace/spark_jobs/gold
spark-submit $J/build_project_profitability.py --batch-date 2026-01-14
spark-submit $J/build_department_finance.py --batch-date 2026-01-14
```

| Check | Expected | Result |
| :--- | ---: | :---: |
| HR Silver inputs: SCD2 versions / current; timesheet partitions | – | 1,204 / 1,200; 14 ✅ |
| `gold_project_profitability` / `_summary` rows | one row per project-month / per project | 800 / 800 (all 14 days are in 2026-01) ✅ |
| Net revenue = `SUM(silver_invoices.amount_eur)` | 25,261,743 | 25,261,743 (28,357,223 invoiced − 3,095,480 from 450 credit notes) ✅ |
| Billable hours = `SUM(silver_timesheets.hours)` | 82,944 | 82,944 ✅ |
| Timesheets with no / more than one SCD2 version | 0 / 0 of 26,711 | 0 / 0 ✅ |
| Labour cost (point-in-time) / gross margin | – | 4,381,633 / 20,880,110 |
| `gross_margin_pct` NULL (net revenue ≤ 0) | – | 27 projects (25 with negative net) |
| `gold_department_finance` rows; `SUM(expense_count)` | 42; 6,552 | 42; 6,552 ✅ |
| Headcount and utilization filled | all 42 rows | 42 ✅ |
| Available hours, e.g. Consulting | 318 × 10 weekdays × 8 = 25,440 | 25,440 ✅ |
| Billable utilization by department | ≤ 100% | 82.7% (Operations) – 88.0% (Consulting) ✅ |
| Gold audit status | no FAIL | no FAIL. WARN: `budget_overrun` on 1 of 800 projects (a business signal) ✅ |
| Re-run an old date (fix for Hnin's review): `build_department_finance.py --batch-date 2026-01-05` after the 2026-01-14 run, code at 33b0625 | same mart; Data utilization stays 86.0% (was 286.7% before the fix) | identical 42 rows, Data 86.0%, all six departments unchanged ✅ |
| `hours_without_capacity` on that re-run | 0 of 26,711 timesheets | 0 of 26,711 ✅; 14 Gold checks, no FAIL, no WARN |

## 5. CRM (Li)

Measured 2026-12-03 on the Docker setup, with the code committed together with this update (on top of `dcd1efc`).

### 5.1 14-day reconciliation (`2026-01-01` – `2026-01-14`)

On the real Bronze, in a one-off `spark-master` container with `spark-submit --master local[2]`:

```bash
J=/opt/workspace/spark_jobs/silver
spark-submit $J/run_crm_range.py --start-date 2026-01-01 --end-date 2026-01-14
spark-submit $J/transform_projects.py --batch-date 2026-01-05
# counted ("before"), then re-ran the same date and counted again ("after"):
spark-submit $J/transform_crm_events.py --batch-date 2026-01-05
spark-submit $J/transform_projects.py --batch-date 2026-01-05
```

(`spark-submit` is `/opt/spark/bin/spark-submit`, with `PYTHONPATH=/opt/workspace`.)

| Check | Expected (SANITY_CHECKS) | Result |
| :--- | ---: | :---: |
| `silver_clients` rows | 300 | 300 ✅ |
| `silver_projects` rows / quarantined | 800 / – | 800 / 0 ✅ |
| `silver_crm_events` rows / quarantined | 42,507 raw | 42,507 / 0 ✅ |
| Distinct `event_id` | – | 42,507 ✅ |
| `VIP_CORP_001` events | 19,151 (45.05%) | 19,151 (45.05%) ✅ |
| Events quarantined as `unknown_client_id` | – | 0 |

Typed payload columns: `latency_ms` 12,011, `severity` 6,808, `arr_delta_eur` 4,176, `path` 14,563,
`meeting_type` 4,949 non-null rows.

**Idempotency (re-run of `2026-01-05`):**

| Count | Before | After |
| :--- | ---: | ---: |
| `silver_crm_events`, all dates | 42,507 | 42,507 |
| `silver_crm_events`, `2026-01-05` | 2,985 | 2,985 |
| `silver_quarantine/crm_events` | 0 | 0 |
| `silver_projects` / its quarantine | 800 / 0 | 800 / 0 |
| Audit rows `silver_crm_events` (9 per day × 14), all PASS | 126 | 126 |
| Audit rows `silver_projects` (4 × 2 batch dates), all PASS | 8 | 8 |

### 5.2 200-day check (`2026-01-01` – `2026-07-19`)

Isolated root, on the Docker cluster:

```bash
R=/opt/workspace/lakehouse/_verify_crm200
spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/bronze/run_bronze_range.py \
  --start-date 2026-01-01 --end-date 2026-07-19 --lakehouse-root $R
spark-submit --master spark://spark-master:7077 /opt/workspace/spark_jobs/silver/run_crm_range.py \
  --start-date 2026-01-01 --end-date 2026-07-19 --lakehouse-root $R
```

The directory already held an earlier CRM load, so this run also replaced existing partitions. The CRM Silver step
(200 days) took 791 s.

| Check | Expected (SANITY_CHECKS §1.C) | Result |
| :--- | ---: | :---: |
| `crm_events` Bronze → Silver / quarantined | 601,497 | 601,497 / 0 ✅ |
| Distinct `event_id` | – | 601,497 ✅ |
| `VIP_CORP_001` share | ~45% | 270,855 (45.03%) ✅ |
| `silver_projects` rows / quarantined | 800 / – | 800 / 0 ✅ |
| Typed columns: `latency_ms` / `severity` / `arr_delta_eur` / `path` / `meeting_type` | – | 168,302 / 95,997 / 60,453 / 205,027 / 71,718 |
| Audit rows `silver_crm_events` (9 per day × 200) | – | 1,800, all PASS |
| Audit rows `silver_projects` | – | 4, all PASS |

So no event had an unknown client, a badly typed numeric value or a missing payload field in the 200 days.

### 5.3 Tests

Last run 2026-12-14: `docker compose run --rm spark-master pytest -q --ignore=tests/test_reporting_dq_health.py`:
166 passed, 2 skipped (no Streamlit in the Spark image). The ignored file needs pandas, which the image does not have;
the reporting tests are run with `uv run pytest tests/test_reporting_*.py`.

| Test | Covers |
| :--- | :--- |
| `tests/test_clients_pipeline.py` | Bronze metadata, cleansing, quarantine reasons (incl. duplicate `client_id`), audit rows, re-run idempotency, DQ gate |
| `tests/test_crm_events_pipeline.py` | Payload typing, client join, unknown client quarantined (and not winning dedup over a valid copy), badly typed and missing payload fields (WARN, row kept), quarantine reasons (malformed, missing client, bad type / timestamp / payload, duplicate `event_id`), deterministic tie, raw timestamp kept, no row lost, audit rows, re-run idempotency, failed schema check writes nothing |
| `tests/test_silver_projects.py` | Typing, quarantine reasons (unknown client, bad budget / status, missing id, duplicate), audit rows, re-run idempotency |
| `tests/test_silver_schema_gate.py` | A failed `expected_schema` check keeps the published `silver_clients` / `silver_projects` unchanged |

Since `expected_schema` was added to `silver_clients`, `silver_projects` and `silver_crm_events` (2026-12-13), a run writes
5, 5 and 10 audit rows respectively. The audit row counts in §5.1 and §5.2 are from runs made before that.

### 5.4 Skew evidence
Method, before/after metrics, limits and Spark UI screenshots: [`architecture.md` §5](./architecture.md).

### 5.5 Notes
- The new `silver_crm_events` schema differs from an earlier local prototype; an existing table with the old schema has
  to be removed or moved aside before the first run.
- Every job that needs projects reads `silver_projects`; only `transform_projects.py` reads `bronze/projects`.
- Not covered here: `gold_client_engagement` (§6.3) and DAG wiring (§6.2). The CRM dashboard view is
  `reporting/views/crm.py`, tested by `tests/test_reporting_crm.py`.

## 6. Gold, Orchestration & Reporting

### 6.1 HR & eNPS Gold (Hnin)

Definitions: `docs/architecture.md` §2.3. Ran all four jobs with `batch_date = 2026-01-14` on the 14-day Silver
(last run 2026-12-14, after the PR #13 review fixes: all four tables have the same rows as before them, apart from
`_gold_updated_at` and the random `comment_id`). Switching from `_batch_date` to `survey_date` changed no row: every
survey date equals its batch date here. The only difference is 4 comment scores that are now hidden (see below).

| Table | Result |
| :--- | :--- |
| `gold_hr_enps_analytics` | 87 cells; Σ `respondent_count` = 742 = employees with a valid response in the wave ✅; Σ `headcount` = 1,200 (wave 1 start); company eNPS = (53 − 543) ÷ 742 × 100 = **−66.04**; attrition windows not complete yet (first departure is after day 14) |
| `gold_employee_churn_features` | 1,200 rows (= active on the as-of date ✅); 742 responded to wave 1; cut-off 2026-01-15 on the 14-day slice (wave 1 only reaches Jan 14 here; 2026-01-17 on 200 days); all labels NULL (`label_observed = false`) because the 90-day horizon isn't in the data yet — correct, not "stayed" |
| `gold_hr_attrition` | 54 cells; compa buckets: `below_0.90` 296 · `0.90-1.10` 628 · `above_1.10` 276 employees |
| `gold_survey_comments` | 8,103 = 7,361 answer comments (7,422 valid answers − 61 blank) + 742 overall comments ✅; no `emp_id` / `survey_id` / `survey_date`; small groups (< 5 people): 2,541 comments without seniority / work mode, of which 57 also without eNPS category and department; 4 of those are Q01 / OVERALL rows, whose score is hidden too (0 rows show an eNPS score without its category) |
| Company driver averages (from `avg × n`) | Q02 3.08 · Q03 3.07 · Q04 3.29 · Q05 3.08 · Q06 3.20 · Q07 3.03 · Q08 3.18 · Q09 3.09 · Q10 2.92 (e.g. 742 Q02 answers, 743 Q10) |
| DQ audit | 40 Gold audit rows (34 ERROR, 2 WARN, 4 INFO), all PASS |
| Tests | `tests/test_gold_hr_enps.py`, 26 passed, on a hand-computable fixture: cell placement by the version valid on the survey date (incl. an employee who changed department between wave start and answering), eNPS, driver averages and their answer counts, headcount and 90-day attrition incl. a pre-wave leaver excluded, completeness following the data (not `batch_date`) and surviving an old-date re-run; churn cut-off / as-of, compa ratio vs peer median, timesheet features, wave-1 scores (not wave 2), label 1 / NULL / 0 as the horizon gets observed and kept on an old-date re-run, **post-cut-off raise and timesheet change no feature**, **late-arriving timesheet and survey excluded** (the survey still counts in analytics and comments, in the cell of its `survey_date`), backdated termination counted in churn and attrition, separate wave partitions + re-run, unknown wave no-op; attrition buckets; comments without identifiers, salted non-reproducible ids, small-group suppression incl. the eNPS score; before the first wave all four jobs are a no-op, also when Bronze was loaded for later days first (Silver survey tables exist but are empty), but fail if Bronze has surveys up to the batch date and Silver does not; an empty Silver input or an empty result fails the gate and leaves each of the four tables untouched; a second survey in a wave, or one delivered in two batches, counts once, does not move the churn cut-off, and does not replace a survey already known at the cut-off; the leakage check finds late data and stops the job; a wave-2 run keeps the audit rows of wave 1; suppression per eNPS category; answers without a valid response still count in driver averages, churn features and comments; re-running each job gives the same rows |
| QA review | `lakehouse-qa-reviewer`: 1 blocker fixed (unsalted `comment_id` hash was reversible to the employee → per-run salt, exact date dropped, small-group suppression). Should-fix fixed: labels / completeness use the data horizon, not `batch_date`; backdated terminations counted; deterministic departure pick; `n_qXX` answer counts; driver-answer reconciliation and one-response-per-wave checks (the second is a WARN since PR #13; replacing two that couldn't fail); late timesheets excluded. Found when rebasing: all four jobs crashed when `silver_survey_responses` did not exist yet (2026-01-01..08 on a fresh daily run); now a no-op. Second review (2026-12-13): no blockers. Fixed: suppression ignored `enps_category`, so 295 comments could be narrowed to one person; missing test for answers whose response is quarantined; re-run test. Third review (2026-12-13): no blockers. Fixed: the Q01 / OVERALL score gave a suppressed eNPS category away (2 people). PR #13 review (2026-12-14): empty input overwrote a mart with 0 rows; a repeated survey failed the jobs; the leakage check could not fail; a wave-2 run deleted the audit rows of wave 1. QA of those fixes: 1 blocker fixed (the new empty-input check failed the jobs on Jan 1–8 when Bronze was loaded first), plus the cut-off moved by a late second survey and four test gaps. |

No employee answers twice in a wave and no `survey_id` is in two files in the 200 days (DuckDB on the landing files), so the
repeated-survey rule is only covered by tests.

**Churn model (bonus), 2026-12-15**, on the 200-day Gold tables (`lakehouse/full200`, §7), design in
`docs/architecture.md` §2.3. Training: wave 1, 1,200 employees, 40 leavers (labels until 2026-04-16). Test: snapshot with
cut-off 2026-04-21, 1,157 employees, 70 leavers (labels until 2026-07-19). Fixed settings, no tuning, scikit-learn 1.9.1.

| Model | Test ROC-AUC (95% interval) | Average precision | Share of all leavers in the top 10% of scores | Leaver rate in the top 10% (115 people) |
| :--- | :---: | :---: | :---: | :---: |
| Logistic regression | 0.84 (0.79–0.88) | 0.31 | 44% (31 of 70) | 27% |
| Random forest | 0.82 (0.77–0.86) | 0.27 | 43% (30 of 70) | 26% |
| Gradient boosting | 0.82 (0.77–0.86) | 0.25 | 40% (28 of 70) | 24% |
| Isolation Forest (no labels, comparison) | 0.64 (0.57–0.71) | 0.13 | 27% (19 of 70) | 17% |

The leaver rate of all test employees is 6.1% (70 of 1,157), so the top 10% of logistic regression has about 4.5 times
as many leavers as average. The test snapshot passed all its `ERROR` checks, incl. `no_feature_leakage` = 0 of 1,157 rows
and `population_reconciliation` (audit name `gold_employee_churn_features_wave_2_cutoff_2026-04-21`; built before its
uniqueness check was renamed to the table key `(emp_id, cutoff_date)`).

- The intervals of the three supervised models overlap, so none is clearly better. With 40 training leavers the
  non-linear models gain nothing over the linear one. Isolation Forest is far lower: leavers are only a little unusual,
  so the labels matter.
- Top features (ROC-AUC drop when shuffled): `compa_ratio` (pay below colleagues) and `months_since_promotion` are
  the top two in all three supervised models, `enps_score` is in the top 4, work mode and distance in the top 7. Logistic regression signs:
  lower pay, a longer wait for a promotion, a lower eNPS and a longer commute go with leaving.
- Exploration of the training snapshot only (`ml/explore_churn_features.py`): 3.3% leave (35 of 40 voluntary), 17.5%
  did not answer wave 1. Leavers vs stayers: eNPS 2.4 vs 4.7, `compa_ratio` 0.90 vs 1.00, 42 vs 24 months since the
  last promotion. Onsite workers leave more often (6.3%) than hybrid and remote ones (2.2%, 2.4%). Strongly related:
  `months_since_promotion` and Q05 (r = −0.82), `compa_ratio` and Q03 (r = 0.77).
- An earlier version chose a model by random cross-validation on the training data (it chose logistic regression).
  That was removed: churn models are compared out-of-time only. The test scores did not depend on it and stay the same.
- Tests: `tests/test_churn_model.py`, 10 passed on made-up data, incl. "flipping the test labels mirrors every test
  ROC-AUC" (no model sees the test labels) and "Isolation Forest ignores the training labels".

Not covered: the holdout (the teacher's 70 days, runbook §8).

### 6.2 Airflow DAG & DQ gates (Hnin)

Run with `airflow dags backfill` (LocalExecutor, Spark master + 1 worker): on 2026-12-13 into an empty lakehouse and its
own Airflow database; the Jul 19 rows on 2026-12-15 on a copy of the 200 days. Design: `docs/architecture.md` §7.1.

| Check | Result |
| :--- | :--- |
| Jan 8 (no surveys), Jan 9 (first survey day), Jan 10 (Saturday, no `fx_rates` file) | 3 × 25 tasks succeeded, every one on the first try; 24, 31 and 36 minutes |
| Re-run of Jan 9 after Jan 10 | 25 tasks succeeded. All 36 tables have the same row counts, `dq_audit_results` has 385 rows before and after and no duplicate check. Content is equal except `_batch_date` of the full-load tables and `total_count` of 8 Jan 9 audit rows on SCD2 / Gold tables (they now include Jan 10), all still PASS |
| Silver gate for Jan 8 after surveys exist | Passed: 8 tables expected, survey tables not among them |
| `gold_project_profitability` (added 2026-12-14 after PR #11) | Both Finance Gold jobs and the Gold gate run for Jan 5 with the DAG's arguments on 14 days of data, outside Airflow: the gate stops while `gold_department_finance` has no results from this run, and passes with all 3 tables (37 checks, 1 WARN) |
| `gold_client_engagement` (added 2026-12-14 after PR #17) | The job and both gates run for Jan 3 with the DAG's arguments on 3 days of data, outside Airflow: the Gold gate stops while `gold_client_engagement` has no results from this run and passes with all 4 tables. The Silver gate also passes with the new `silver_clients` checks (PR #18) |
| A failed task blocks the rest | In a first attempt all Bronze jobs failed (next row): 2 retries each (retries was 2 then, now 1), everything after them `upstream_failed`, nothing further ran |
| Airflow and Spark user | Airflow ran as 50000 and the worker as 185, so no job could write. Now both are 185. Start on an empty database checked: admin user is created (with the old `airflow-init` it was not, while init still exited 0) |
| Jul 19 again, on a copy of the 200-day lakehouse from §6.4 (2026-12-15, Windows laptop, at `ed2f53c`) | The copy is in `lakehouse/` (the DAG's folder); `lakehouse/full200` was not changed. Jul 19 was already done by `run_backfill.py`, so this repeats a finished date with all 25 tasks, including `gold_project_profitability` and `gold_client_engagement`. All succeeded: the 5 Bronze jobs on their third try (next row), the others on the first. 3 h 50 min (Bronze 13 min, Bronze gate 20, Silver 97, Silver gate 6, Gold 88, Gold gate 6). Afterwards `scripts/check_sanity_counts.py` on the copy still gives 74 of 74 (and 8 INFO), with no check stored twice for the same table and date; row counts per table were not compared before and after, as they were for Jan 9. Why it was so slow was not measured. Probably reading Delta files through the Windows Docker folder: the tables have about 88,000 files and the `dq_audit_results` log 2,034 commits. On the same laptop Jan 8–10 took 24–36 minutes in an almost empty lakehouse; on the Mac the runner needed 81 s for Jul 19 (§6.4) |
| Old `.env` with `AIRFLOW_UID=50000` | Happened again in the first attempt of the Jul 19 run: the 5 Bronze jobs failed twice each (1 retry) with `Permission denied` on `lakehouse/spark-events` while Spark was starting, before any table was written, and nothing after them ran. Fixed as in `docs/runbook.md` §1 (`AIRFLOW_UID=185`, empty `./logs`, restart), then the same run was started again with `--reset-dagruns` |
| Tests | `test_dag_landing.py` (3), `test_dq_layer_gate.py` (10), `test_dag_structure.py` (10, needs the Airflow image, skipped in CI) |
| QA review | `lakehouse-qa-reviewer`: 1 blocker (`airflow-init`, above) and gate gaps fixed: partial re-run of Jan 1–8, empty `silver_clients` / `silver_projects`, churn features without wave 1 |

Not covered: native Linux, a gate stopping a real Airflow run on bad data (only tested in pytest), and a late date that
Airflow runs first (Jul 19 had already been run by `run_backfill.py`); `depends_on_past` on `dq_silver_gate` (added after the review of PR #16, only
checked in Airflow's code and `test_dag_structure.py`; the Jul 19 run used `-I`, which skips it). The Jan 8–10 runs were made before PR #14 (clients are checked before they are written,
`expected_schema` for the CRM tables), the PR #13 review fixes (same HR Gold rows on the 14 days, 16 more audit rows) and PR #18 (`silver_clients`: duplicates go to
quarantine, 3 more audit rows).

### Dashboard view 2: HR, Attrition & eNPS Pulse (Hnin)
`reporting/views/hr_enps.py`, checked 2026-12-14 on the 14-day local Gold tables (one survey wave, 2026-01-09 to 2026-01-14).

| Check | Result |
| :--- | :--- |
| Company tiles | eNPS −66.0, 742 respondents, headcount 1,200; the same as `gold_hr_enps_analytics` above |
| eNPS by department | Engineering −71.1, Finance −67.2, Data −66.4, Consulting −65.5, Sales −59.0, Operations −57.1 |
| Recomputed with plain SQL | Group eNPS, respondents, driver averages and headcounts for every department × work mode selection, plus the comment counts: 1,232 values, 0 different (before the PR #15 review, so including the seniority groups that filters no longer offer) |
| Small groups | No group has to be hidden on the 14 days. Smallest ones the page offers: seniority 32 respondents, department × work mode 14 respondents and 24 employees, department × compa-ratio 18 employees. 200 days: see §7 |
| Attrition | 0 leavers, shown as "not final yet" because the 90 days end on 2026-04-08. The charts and the change since the previous wave were checked with made-up data; 200 days: see §7 |
| Comments | 8,103 comments with 128 different texts (per question), so identical texts are shown once with a count |
| Tests | `tests/test_reporting_hr_enps.py`, 16 passed: eNPS and driver averages from counts, hidden small groups, no seniority or compa-ratio groups with filters that would reveal them, comment scores with their scale, attrition rates, change since the previous wave, filters, text search, empty tables |
| PR #15 review (Li) | Fixed: groups of fewer than 5 people could be calculated by comparing filter settings. Every result the page offers was written as an equation and solved for the small groups (14 days): before, 14 seniority groups and 3 compa-ratio groups could be calculated; now 0. The average score of a comment no longer changes with the filters, because two filtered averages gave the score of single comments. Also added: response rate, "so far" while the 90 days are open, attrition groups with headcount when nobody has left, company eNPS next to a filtered result, one scale per comment score |
| Look | Checked in a browser, light and dark, also with made-up second-wave data |

### Dashboard view 4: Pipeline & Data Quality Health (Hnin)
`reporting/views/dq_health.py`, checked 2026-12-13 on the 14-day local `dq_audit_results` (Finance Silver not run locally).
The numbers below were recomputed with DuckDB on 2026-12-14 (at `dda7dd2`), from the Bronze and quarantine tables and not only from
the audit table: all equal. Before that update the page showed 80,862 rows and 847 checks. The extra 15,600 rows are
employees: `transform_employees_scd2` was re-run for Jan 1–13, because its older runs had written no `quarantine_ratio`.
The extra 67 checks come from that run (39) and from re-running `transform_surveys` after the PR #9 fixes (28).

| Check | Result |
| :--- | :--- |
| Quarantine rate, daily sources | 10.1% = 9,702 / 96,462 rows with a Silver quarantine result (of 108,158 ingested; the other 11,696 are Finance, not run locally) |
| `timesheets` / `employee_surveys` | 26.6% (9,657 / 36,368) / 5.7% (45 / 787) |
| Checks passed, warnings, failures | 96.7% of 914, 30, 0 (after the 98 rows that older local runs had left under old table names were deleted) |
| Tests | `tests/test_reporting_dq_health.py`, 13 passed: rows add up to the ingested rows, lost or extra rows in Silver are an error, findings, run history, last 30 days by default, days that never ran stay blank, filters, unknown status or layer |
| PR #12 review | Fixed: lost rows separated from rows without a quarantine result (0 lost in the 14 days); ✓ for passed and blue instead of green, so the statuses differ for color-blind readers; last 30 days by default; unknown status / layer no longer crashes the page; `employee_surveys` also selects the answers |
| Look | Checked in a browser, light and dark, also with a made-up 200-day audit table that has one FAIL and 900 lost rows. A real FAIL has not occurred yet |

### 6.3 `gold_client_engagement` (Li, 2026-12-13)

Run with `spark-submit` in local mode on copies of the Silver events. Expected values are SQL totals taken directly from
`silver_crm_events`; the job was run twice on each set.

| Check | 14 days | 200 days |
| :--- | ---: | ---: |
| `SUM(event_count)` = Silver rows | 42,507 ✅ | 601,497 ✅ |
| Gold rows = distinct grains in Silver | 13,225 ✅ | 188,326 ✅ |
| `VIP_CORP_001` events | 19,151 ✅ | 270,855 ✅ |
| Critical support tickets | 1,694 ✅ | 23,918 ✅ |
| Open pipeline ARR delta, latest state per opportunity (EUR) | 115,900,181.32 ✅ | 1,190,042,358.81 ✅ |
| HTTP 429 `api_call` events | 622 ✅ | 8,411 ✅ |
| Grains whose p95 latency differs from Silver | 0 ✅ | 0 ✅ |
| Weighted API latency (ms) | 422.38 ✅ | 420.74 ✅ |
| Second run: identical rows | ✅ | ✅ |

Adding up every open-stage event instead would give 150,735,658.85 EUR (14 days) and 2,211,549,152.14 EUR (200
days), because an opportunity is counted once per event. Over the 200 days, 60,453 renewal events belong to 32,556
`(client_id, opportunity_id)` pairs, and no pair ever has more than one stage (only the amount differs).

Tests: `tests/test_gold_client_engagement.py`, 4 passed: metrics per grain, re-run and audit rows, and a failed gate
(empty source, NULL `client_id`) that leaves the published table unchanged.

### 6.4 Backfill runner `run_backfill.py` (Hnin)
Same jobs, order and gates as the DAG in one Spark session (`docs/runbook.md` §4), checked 2026-12-14. The first two
rows were run before `gold_client_engagement` and the new `silver_clients` checks (PR #18) were added.

| Check | Result |
| :--- | :--- |
| Jan 1–12 into an empty lakehouse | All Bronze, Silver and Gold gates passed; 3–6 minutes per date |
| Stopped by force during Jan 2, then the same command again | Jan 1 skipped, Jan 2 started again. All 29 tables match an uninterrupted run of Jan 1–3: same rows and content apart from timestamps and run ids, 313 audit rows in both. Only Finance Gold sums differ, by less than 0.0000001 EUR (order in which Spark adds doubles) |
| `gold_client_engagement` (added 2026-12-14 after PR #17) | Jan 4 run on top of a lakehouse with Jan 1–3: the three finished dates were skipped and all gates passed. The Gold gate expects the new table; it has 3,730 rows from 11,922 CRM events. 9 minutes, 2 of them for Gold |
| 200 days (Li, 2026-12-14, MacBook Air M4, `local[8]`, 6 GB driver, at `0db7f83`) | 200 dates in one call, no error, all Bronze, Silver and Gold gates passed. 2 hours: median 36 s per date, last date 81 s with Gold; the slowest job took 10 s. Results: §7 |
| Tests | `tests/test_run_backfill.py`, 9 passed: every Silver and Gold job of the DAG is included, each called with the right date, folders and run id, order, Gold after the last date, restart after a failed job or gate, gaps and missing files stop the run before it starts |

Not covered: a table-by-table comparison with Airflow's output for the same dates. Possible now for Jul 19: `lakehouse/full200` has the runner's version, `lakehouse/` the Airflow version (§6.2).

## 7. Full 200-day backfill & holdout readiness
The 200-day lakehouse from §6.4 (`lakehouse/full200`), checked 2026-12-15 with `scripts/check_sanity_counts.py`
(DuckDB, read-only) against `docs/SANITY_CHECKS.md`; where it gives no number, against the earlier checks in this file.

| Check | Expected | Result |
| :--- | ---: | :---: |
| All checks on 200 days / on the first 14 dates (`--days 14`) | – | 74 of 74 / 61 of 61 passed ✅ |
| Raw rows in Bronze, all 10 tables; batch dates of the daily tables | 1,516,871; 200 (fx 142, surveys 16) | equal ✅ |
| Bronze rows = Silver + quarantine (timesheets, invoices, expenses, CRM events, survey responses) | 0 lost | 0 ✅ |
| SCD2 versions / employees / departures / first departure | 1,399 / 1,200 / 113 / 2026-02-24 | equal ✅ |
| SCD2 versions with the same `emp_id` and `valid_from` | 0 | 0 ✅ |
| Timesheets after a departure, quarantined | 4,035 | 4,035 ✅ |
| `silver_fx_rates_daily` rows, NULL rates | 1,200, 0 | 1,200, 0 ✅ |
| Orphan invoices quarantined; distinct `exp_id` | 648; 92,264 | equal ✅ |
| CRM events / of `VIP_CORP_001` | 601,497 / 270,855 | equal ✅ |
| Valid survey responses | 1,943 | 1,943 ✅ |
| Gold = Silver: CRM events, expenses, invoice revenue (EUR), survey respondents | difference 0 | 0 ✅ |
| `gold_client_engagement` rows | 188,326 | 188,326 ✅ |
| Churn wave 1: employees, cut-off, open labels, leavers | 1,200, 2026-01-17, 0, 35–45 (about 40 from the landing files) | 1,200, 2026-01-17, 0, 40 ✅ |
| Failed ERROR checks; a check stored twice for one table and date | 0; 0 | 0; 0 ✅ |

The first 14 dates also give the exact SANITY_CHECKS §1 numbers, e.g. 26,711 valid timesheets, 84 FX rows, 43 orphan
invoices, 450 credit notes, 6,552 distinct expenses, 19,151 VIP events and 38 quarantined survey answers.

**Warnings:** 870 `WARN` results over the 200 days, all from soft rules. Most flag errors the course data contains on
purpose: `silver_timesheets` quarantine ratio (200 dates) and duplicates (196), orphan invoices (180),
`silver_expenses` quarantine ratio (154: about 9% duplicates, above the 8% threshold), post-termination timesheets
(130), duplicate survey responses (8) and one survey quarantine ratio. One is a business finding, not a data error:
395 of 800 projects over budget (`budget_overrun`). Not a single `ERROR` failed.

**Dashboard:** all 5 pages load on the 200 days without an error. View 2: the smallest group it can show has at least
18 people in wave 1 and 19 in wave 2, both for respondents per department × work mode and for employees per
department × compa-ratio bucket. That is above the limit of 5, so no group needs hiding. Attrition within 90 days of
each wave's start: wave 1 33 of 1,200 (28 voluntary), wave 2 68 (61 voluntary); eNPS −68.0 and −69.5. The churn
label counts a slightly later window (90 days from the 2026-01-17 cut-off), so wave 1 has 40 leavers there.

Not covered: the holdout (`2026-07-20` to `2026-09-27`), which only the teacher has.
