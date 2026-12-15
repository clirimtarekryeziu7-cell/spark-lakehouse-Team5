# Operations Runbook

How to set up, run, backfill and repair the pipeline. Design and reasons: [`architecture.md`](./architecture.md).

---

## 1. Prerequisites & Environment Setup

- **Required:** Docker Desktop (with Docker Compose v2) with about 8 GB of memory or more. On Windows, Docker (WSL 2) gets half of
  the RAM by default. Check it with `docker info --format "{{.MemTotal}}"` (in bytes); to raise it, set `memory=8GB` under
  `[wsl2]` in `%UserProfile%\.wslconfig`, run `wsl --shutdown` and start Docker again.
- **Optional (local linting / IDE support):** [`uv`](https://docs.astral.sh/uv/) (Python 3.11–3.12)

1. Create your local environment file from the template:
   ```bash
   cp .env.example .env
   ```
   Keep `AIRFLOW_UID=185`. That is the user of the Spark containers: the Airflow task creates the table folders and
   the Spark worker writes into them, so both need the same user. An older `.env` may still have `50000`:
   change it, empty `./logs` (its folders belong to the old user), then `docker compose up -d`.
   On native Linux, also give that user the output folders once: `sudo chown -R 185:0 logs lakehouse`. Afterwards
   your own user needs `sudo` to change or delete files there.

2. Build and start the local stack:
   ```bash
   docker compose up -d --build
   ```
   To include the optional local **MinIO** S3-compatible object store:
   ```bash
   docker compose --profile minio up -d --build
   ```

3. Verify all services are healthy:
   ```bash
   docker compose ps
   ```

---

## 2. Downloading & Verifying the Landing Dataset

Configure the Cloudflare R2 credentials provided by your instructor in `.env` (`R2_ACCOUNT_ID`, `R2_BUCKET_NAME`, `R2_PREFIX=course-2026`, `R2_STUDENT_ACCESS_KEY_ID`, `R2_STUDENT_SECRET_ACCESS_KEY`). The downloader reads `MANIFEST.sha256` under `R2_PREFIX`, downloads and verifies the ZIP archive, and extracts the 200-day dataset (`2026-01-01` – `2026-07-19`) into `./data/landing`.

### macOS / Linux / Git Bash
```bash
# Download & verify using MANIFEST.sha256 from Cloudflare R2 (.env)
./scripts/download_data.sh

# Force re-download if ./data/landing already exists
./scripts/download_data.sh --force

# Verify existing ./data/landing without re-downloading
./scripts/download_data.sh --verify-only
```

### Windows (PowerShell)
```powershell
# Download & verify using MANIFEST.sha256 from Cloudflare R2 (.env)
.\scripts\download_data.ps1

# Force re-download if .\data\landing already exists
.\scripts\download_data.ps1 -Force

# Verify existing .\data\landing without re-downloading
.\scripts\download_data.ps1 -VerifyOnly
```

### Inside the Spark Container (no local Python/uv required)
```bash
docker compose run --rm spark-master python3 /opt/workspace/scripts/download_data.py
```

---

## 3. Running Individual PySpark Jobs

Execute PySpark jobs inside the `spark-master` container against the local Spark cluster (or `local[*]`):

```bash
# Reference Bronze job (clients)
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/bronze/ingest_clients.py \
  --batch-date 2026-01-01

# Reference Silver job (clients + quarantine + sample DQ audit)
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/silver/transform_clients.py \
  --batch-date 2026-01-01
```

### Running Unit Tests
```bash
docker compose run --rm spark-master pytest -v

# DAG structure tests need Airflow and its database, so CI and the Spark container skip them
docker compose up -d postgres
docker compose run --rm --no-deps airflow-scheduler \
  bash -c "pytest -p no:cacheprovider /opt/workspace/tests/test_dag_structure.py"
```

---

## 4. Daily Runs & Historical Backfills (Airflow)

Keep `medallion_daily_pipeline` **paused** in the Airflow UI and run dates with `backfill`, which also works while
paused. Unpausing starts a run for the latest date, which has no landing files: it waits 10 minutes and fails.

```bash
# One date, or a range (dates run one after the other)
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline \
  --start-date 2026-01-08 --end-date 2026-01-10

# Run a finished date again
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline \
  --start-date 2026-01-09 --end-date 2026-01-09 --reset-dagruns -y
```

**After a failed date:** the backfill stops there. Never use `--continue-on-failures`: Gold is rebuilt from all of
Silver, so it would silently miss the failed date. Fix the cause, then run the backfill again from the failed date with
`--rerun-failed-tasks` (only the failed tasks) or `--reset-dagruns -y` (the whole dates again). Without one of them the
backfill does nothing, because the failed tasks stay failed.

A date's Gold also waits until the **previous Airflow run** (by date) passed `dq_silver_gate`. That covers the next
new date, but not every case: if a re-run of an old date fails, fix it before running new dates. Dates loaded with
`run_backfill.py` are not Airflow runs and are not checked. List failed runs with:

```bash
docker compose exec airflow-scheduler airflow dags list-runs -d medallion_daily_pipeline --state failed
```

**Time:** 24–36 minutes per date on one laptop (2 worker cores), measured on Jan 8–10. Most of it is starting Spark
once per task. At that speed 200 dates would take more than 4 days, so use the runner below for long ranges.

### Many dates: `run_backfill.py`
Same jobs, order and DQ gates as the DAG, but one Spark session for all dates. Gold is built once, after the last date
of a call, because it is rebuilt from all of Silver anyway. Airflow stays the normal way to run the pipeline.

```powershell
docker compose run --rm --no-deps -e SPARK_MASTER_URL="local[8]" spark-master python3 /opt/workspace/spark_jobs/run_backfill.py --start-date 2026-01-01 --end-date 2026-07-19 --driver-memory 6g --lakehouse-root /opt/workspace/lakehouse/full200
```

- Start with an empty lakehouse folder (`lakehouse/full200` here) and let nothing else write to it.
- After a stop or crash, run the same command again: finished dates are skipped, the interrupted date starts again.
- `--max-days 20` ends the call after 20 dates. Progress is in `_backfill/done.csv`, seconds per job in `timings.csv`.
- If a job or gate fails, the run stops with the error. Fix the cause and run the same command again.
- **Time:** 3–6 minutes per date on a 4-core laptop (Jan 1–12); one date in its own call took 9 minutes, 2 of them for Gold. All 200 dates took **2 hours** on a MacBook Air M4
  (`local[8]`, `--driver-memory 6g`): 36 s per date, the last one 81 s with Gold. No job took longer than 10 s.
- **Check the result:** `uv run python scripts/check_sanity_counts.py lakehouse/full200 --days 200` compares it with
  `docs/SANITY_CHECKS.md` in a few seconds (`--days 14` for the first 14 dates). It only reads. It exits with 1 if a
  check fails or a table is missing (`--allow-skip` accepts missing tables).

**Churn features for wave 2:** the DAG builds wave 1. For wave 2 run `build_employee_churn_features.py` by hand
(section 3) with `--cutoff-wave 2` and the last loaded date as `--batch-date`. Wait until 2026-05-28 is loaded: before
that, the label is still NULL for everyone who has not left. Its checks are stored as
`gold_employee_churn_features_wave_2`. If one fails, the job stops, but the DAG's Gold gate ignores it: fix the cause and run the job again by hand with the same `--batch-date`.

**Holdout (`2026-07-20` to `2026-09-27`):** same command with those dates, on top of the 200 days. If the Airflow
database still has older test runs, check `list-runs` first: when the latest one did not succeed, the first holdout
date waits for it forever. Then add `--ignore-first-depends-on-past` (`-I`) to the first holdout backfill. In an empty
lakehouse wave 1 is missing and no churn features are built.

---

## 5. Idempotency Verification Procedure

1. Run a few dates, then note the row count and the content of every table.
2. Run one of the earlier dates again with `--reset-dagruns -y`.
3. Compare. Row counts must be equal. Only these differences are expected:
   - technical columns (`_ingested_at`, `_silver_updated_at`, `run_id`, `checked_at`) and the random `comment_id`;
   - `_batch_date` in the full-load tables (`clients`, `projects`, `survey_questions`): the date of the last run;
   - `total_count` of audit checks on tables built from all dates (SCD2, Gold): they now also count the later dates.

Result for Jan 9 (2026-12-13): all 36 tables have the same row counts and no other difference. Details:
`docs/qa_verification.md` §6.2.

---

## 6. Service Web UIs

| Service | URL | Notes |
| :--- | :--- | :--- |
| **Apache Airflow** | `http://localhost:8080` | Default login: `admin` / `admin` |
| **Spark Master UI** | `http://localhost:8081` | Cluster workers & active applications |
| **Spark Worker UI** | `http://localhost:8082` | Worker executors & logs |
| **Spark History Server** | `http://localhost:18080` | Completed job stages & skew inspection |
| **Streamlit Reporting App** | `http://localhost:8501` | Reads Gold & DQ tables via DuckDB |
| **MinIO Console** *(optional profile)* | `http://localhost:9001` | Default login: `minioadmin` / `minioadmin` |

---

## 7. Troubleshooting & Resetting State

- **Clean Lakehouse Outputs (keep downloaded `./data/landing`):**
  ```bash
  rm -rf ./lakehouse/*
  ```
- **Full Stack Reset (wipes Airflow Postgres metadata database):**
  ```bash
  docker compose down -v
  docker compose up -d --build
  ```
- **Bronze warns "No <dataset> landing file … but Bronze already holds N rows":** an optional landing file
  (`fx_rates` / `employee_surveys`) disappeared after it was ingested. Bronze keeps the rows on purpose. Check
  `./data/landing` (re-run `download_data --verify-only`). Only if the delivery was genuinely withdrawn, remove that
  date deliberately:
  ```bash
  docker compose exec spark-master python3 -c "from spark_jobs.common.spark_session import get_spark_session; \
  from spark_jobs.common.io import delete_partition; \
  delete_partition(get_spark_session('withdraw'), '/opt/workspace/lakehouse/bronze/<dataset>', '<YYYY-MM-DD>')"
  ```
  This only removes Bronze. Afterwards re-run the Silver/Gold tasks for that date (and later dates for
  full-recompute tables such as `silver_employees_scd2`) so downstream tables, quarantine and `dq_audit_results`
  stop reflecting the withdrawn data.
- **Airflow task fails with `FileNotFoundException … .snappy.parquet` or "Permission denied":** Airflow and the Spark
  worker run as different users. Set `AIRFLOW_UID=185` in `.env` (section 1).
- **`sense_landing_files` fails after 10 minutes:** a mandatory landing file is missing; the task log names it.
  Weekend `fx_rates` and `employee_surveys` are not waited for.
- **`dq_silver_gate` / `dq_gold_gate` fails:** the last line of the task log names the table and check. "only results of
  another run" means that the job did not run in this DAG run: clear its task and everything after it.
  A failed `ERROR` result of a manual run for that date also blocks the gate until the job is re-run.
- **A Spark job hangs at about 0% CPU** ("Initial job has not accepted any resources"): no Spark worker is running, or
  another job uses all its cores (see http://localhost:8081). Start it with `docker compose up -d spark-worker`, or run
  without a cluster: `docker compose run --rm --no-deps -e SPARK_MASTER_URL="local[4]" spark-master ...`. The variable
  `SPARK_MASTER_URL` wins over `spark-submit --master`.
- **Weekend dates have no `fx_rates` file:** this is normal. Silver fills the rate from the last weekday before it.
- **`lakehouse/spark-events` grows to several GB:** these are only the logs for the Spark History Server. Old files can be
  deleted. `run_backfill.py` writes none.
- **The dashboard shows old code after a change on Windows:** keep the page open while you save, or restart it with
  `docker compose restart reporting`.

---

## 8. Churn Model (Bonus)

Needs the Gold tables of the full 200 days (section 4; `lakehouse/full200` below). The daily run builds the training snapshot
(wave 1); the test snapshot is built once by hand. Design: `docs/architecture.md` §2.3.

```powershell
# 1. Test snapshot: cut-off 2026-04-21, labels until 2026-07-19
docker compose run --rm --no-deps -e SPARK_MASTER_URL="local[4]" spark-master python3 /opt/workspace/spark_jobs/gold/build_employee_churn_features.py --batch-date 2026-07-19 --cutoff-date 2026-04-21 --lakehouse-root /opt/workspace/lakehouse/full200

# 2. Train and test the four models (on the host, no Docker, about 2 minutes)
uv run python -m ml.train_churn_model --lakehouse-root lakehouse/full200

# Optional: describe the training snapshot (totals only)
uv run python -m ml.explore_churn_features --lakehouse-root lakehouse/full200
```

The script prints ROC-AUC and the top features and writes `metrics.csv` and `feature_importance.csv` to
`<lakehouse>/ml/churn_model/test_cutoff=<date>/`. A new run replaces only the files of the same test date.
The exploration writes to `<lakehouse>/ml/churn_model/eda/`.

**Holdout:** after loading the 70 days, run step 1 with `--batch-date 2026-09-27 --cutoff-date 2026-07-20 --label-days 70`
and step 2 with `--test-cutoff 2026-07-20`.
