# CorpTech Enterprise Lakehouse (Team 5)

A daily data pipeline for a fictional consulting company, built with **PySpark, Delta Lake, Airflow, DuckDB and Streamlit**.
It loads 10 source datasets (HR, finance, projects, CRM, employee surveys), cleans them through **Bronze, Silver and Gold**
layers with a data quality gate after each layer, and shows the results in a dashboard with four views.

| Document | Content |
| :--- | :--- |
| [`docs/architecture.md`](./docs/architecture.md) | Design and reasons: diagram, SCD2 history, deduplication, skew analysis, DQ checks, DAG |
| [`docs/runbook.md`](./docs/runbook.md) | Setup, daily runs, backfills, troubleshooting |
| [`docs/qa_verification.md`](./docs/qa_verification.md) | What was tested and the results, with the status and owner of each part |
| [`docs/STUDENT_ASSIGNMENT.md`](./docs/STUDENT_ASSIGNMENT.md), [`docs/SANITY_CHECKS.md`](./docs/SANITY_CHECKS.md) | The assignment and the expected numbers |

---

## Repository Layout

```text
spark-lakehouse-Team5/
├── .github/workflows/ci.yml      # Out-of-the-box CI & security workflow (uv, pytest, Gitleaks, Semgrep, Trivy)
├── .gitleaks.toml                # Gitleaks secret scan configuration
├── .semgrepignore                # Semgrep OSS exclusion list
├── docker/
│   ├── airflow/Dockerfile        # Airflow 2.10.5 (LocalExecutor) + PySpark 3.5.5 + Delta JARs
│   ├── reporting/Dockerfile      # Streamlit + DuckDB (with pre-installed delta extension)
│   └── spark/Dockerfile          # Spark 3.5.5 + Delta Lake 3.3.0 + Hadoop-AWS 3.3.4 JARs
├── docker-compose.yml            # Reproducible stack (+ optional --profile minio)
├── pyproject.toml                # Python dependency specification & pytest/ruff config
├── uv.lock                       # Reproducible dependency lockfile
├── .env.example                  # Environment variable template
├── scripts/
│   ├── download_data.py          # Manifest-driven Cloudflare R2 downloader & verifier
│   ├── download_data.sh          # Linux/macOS wrapper (uses uv / python3 / docker)
│   ├── download_data.ps1         # Windows PowerShell wrapper (uses uv / python / docker)
│   └── check_sanity_counts.py    # Read-only check of a lakehouse against SANITY_CHECKS (runbook section 4)
├── dags/
│   └── medallion_daily_dag.py    # Daily Airflow DAG: Bronze -> Silver -> Gold with a DQ gate per layer
├── spark_jobs/
│   ├── common/                   # Spark session, Delta write helpers, landing check, Silver/Gold gate
│   ├── bronze/                   # 5 ingest jobs for the 10 datasets + the Bronze gate
│   ├── silver/                   # Clean, deduplicate, quarantine; SCD2 history; FX to EUR; skew benchmark
│   ├── gold/                     # One job per mart
│   └── run_backfill.py           # Many dates in one Spark session (runbook section 4)
├── dq/
│   ├── framework.py              # `DQCheckResult`, `dq_audit_results` Delta writer, gate runner
│   └── checks.py                 # Reusable checks (keys, schema, rates, partitions)
├── ml/                           # Bonus: churn models and exploration on the Gold feature table
├── reporting/
│   ├── db.py                     # DuckDB `delta_scan` helper
│   ├── app.py                    # Streamlit page frame; loads one module per tab
│   ├── ui.py                     # Shared display helpers
│   └── views/                    # Home page + the 4 views, one file each
├── tests/                        # pytest: Spark jobs, gates, DAG structure, dashboard, downloader
└── docs/
    ├── STUDENT_ASSIGNMENT.md
    ├── SANITY_CHECKS.md
    ├── architecture.md
    ├── runbook.md
    └── qa_verification.md
```

---

## Quickstart

### 1. Prerequisites
- **Docker Desktop** with **Docker Compose v2** (`docker compose`)
- *(Optional)* [`uv`](https://docs.astral.sh/uv/) for local linting/formatting without containers

> **Windows Note:** Running Spark and `pytest` inside the provided Docker containers avoids local Hadoop `winutils.exe` and JVM version issues.

### 2. Configure & Start the Local Stack
```bash
cp .env.example .env
docker compose up -d --build
```
*(To also start a local S3-compatible MinIO server, run `docker compose --profile minio up -d --build`.)*

### 3. Download & Verify the Landing Dataset
The course dataset contains **200 development days** (`2026-01-01` – `2026-07-19`) distributed via **Cloudflare R2** using a SHA-256 manifest (`MANIFEST.sha256`) under `R2_PREFIX=course-2026`. *(An additional **70-day holdout**, `2026-07-20` – `2026-09-27`, is reserved for final grading and out-of-time evaluation.)*

Fill in the `R2_*` variables provided by your instructor in `.env`, then run:

**macOS / Linux / Git Bash:**
```bash
./scripts/download_data.sh
```

**Windows (PowerShell):**
```powershell
.\scripts\download_data.ps1
```

*(Both wrappers invoke `scripts/download_data.py`, which reads `MANIFEST.sha256` from Cloudflare R2, downloads and SHA-256-verifies the listed archive before extracting it into `./data/landing`, and checks all 10 required dataset folders. Pass `--verify-only` / `-VerifyOnly` to re-verify locally without downloading, or `--url` / `-Url` for a direct HTTP mirror.)*

### 4. Run the Pipeline
One date through Airflow, with all gates (the DAG stays paused; `backfill` runs it anyway):
```bash
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline \
  --start-date 2026-01-01 --end-date 2026-01-01
```

Many dates, much faster, in one Spark session. The same command continues after a stop:
```bash
docker compose run --rm --no-deps -e SPARK_MASTER_URL="local[4]" spark-master \
  python3 /opt/workspace/spark_jobs/run_backfill.py --start-date 2026-01-01 --end-date 2026-01-14
```
Both fill `./lakehouse`, which the dashboard reads. Use only one of the two at a time. Times and details: [`docs/runbook.md`](./docs/runbook.md) section 4.

### 5. Open the Dashboard
http://localhost:8501 shows which Gold tables are built, and the four views. Survey results start on 2026-01-09.

### 6. Run Unit Tests
```bash
docker compose run --rm spark-master pytest -v
```

---

## CI & Security Checks

An out-of-the-box GitHub Actions workflow ([`.github/workflows/ci.yml`](./.github/workflows/ci.yml)) runs automatically on pushes and pull requests to `main` and `develop` without requiring paid tokens or external SaaS licenses:

| Job | Checks |
| :--- | :--- |
| **`lint-and-uv`** | `uv lock --check`, `uv sync --frozen --dev`, `ruff check .`, `ruff format --check .`, `bash -n scripts/download_data.sh`, `docker compose config --quiet` |
| **`unit-tests`** | `uv run pytest -v` on Python 3.11 + Temurin Java 17 |
| **`gitleaks`** | Full Git history secret scan via OSS Gitleaks binary ([`.gitleaks.toml`](./.gitleaks.toml)) |
| **`semgrep`** | OSS SAST across Python, Dockerfiles, Compose, and secrets (`semgrep scan`) |
| **`trivy`** | `CRITICAL,HIGH` vulnerability, secret, and Dockerfile/Compose IaC scans (`aquasecurity/trivy-action`) |

Run the local `uv` and Ruff checks before committing:
```bash
uv lock --check
uv run --no-project --with ruff ruff check .
uv run --no-project --with ruff ruff format --check .
```

---

## Local Service URLs

| Service | URL | Credentials |
| :--- | :--- | :--- |
| **Apache Airflow** | http://localhost:8080 | `admin` / `admin` |
| **Spark Master UI** | http://localhost:8081 | — |
| **Spark Worker UI** | http://localhost:8082 | — |
| **Spark History Server** | http://localhost:18080 | — |
| **Streamlit Reporting UI** | http://localhost:8501 | — |
| **MinIO Console** *(optional)* | http://localhost:9001 | `minioadmin` / `minioadmin` |

---

## Main Design Choices

- **Re-runs are safe.** A job replaces exactly one date or rebuilds its whole table, so running a date again never adds rows.
- **No silent data loss.** Rejected rows go to `silver_quarantine/*` with their reasons, and the jobs
  check that no row is lost on the way.
- **Costs use the rate of that day.** Employee history is SCD Type 2, so a raise counts from the day it takes effect.
- **Bad data stops early.** A failed `ERROR` check stops the run, and the Silver or Gold table is not published. A `WARN` is
  logged and shown on the dashboard.
- **Survey privacy.** Comments carry no employee id, and details that point to a small group are hidden (limits:
  architecture section 2.3).

## Team

| Area | Owner |
| :--- | :--- |
| Bronze, HR and eNPS, DAG and gates, dashboard views 2 and 4 | Hnin |
| Finance (FX, invoices, expenses), profitability marts, dashboard view 1 | Cli |
| CRM (clients, projects, events), skew analysis, client engagement mart, dashboard view 3 | Li |

Built on the course starter repository, which provided the Docker stack, the dataset downloader, the Spark session helper
and the `clients` reference jobs.
