> **TEMPORARY HANDOFF FILE — DO NOT COMMIT TO GIT.**
> Keep this file untracked and delete `HANDOFF_MARKETPLACE.md` (alongside `HANDOFF_PROMPT.md`) before pushing or switching `spark-lakehouse-starter` from Private to Public.

# Antigravity Handoff Prompt: `spark-lakehouse` Skills & Plugins Marketplace (Starter Scaffold)

## 1. Context & Goal

The **Student Starter Repository** (`spark-lakehouse-starter`, release `v0.3.0`, commit `632ca94` on `main`) is already built and verified:
- **Reproducible Docker Stack:** Spark `3.5.5` + Delta Lake `3.3.0` + Hadoop-AWS `3.3.4` (`USER spark`), Airflow `2.10.5` (`LocalExecutor` + Postgres 15), Streamlit + DuckDB (`python:3.11-slim`, `USER appuser`, pre-installed `delta` extension), and optional MinIO profile (`docker-compose.yml`).
- **Dataset & Distribution:** **200-day student development dataset** (`2026-01-01` to `2026-07-19`) + **70-day grading holdout** (`2026-07-20` to `2026-09-27`), downloaded via manifest-driven Cloudflare R2 scripts (`scripts/download_data.{py,sh,ps1}` reading `MANIFEST.sha256` under `R2_PREFIX=course-2026`).
- **Reference Pipeline & Tests:** `clients` Bronze → Silver + quarantine + `dq_audit_results` (`spark_jobs/bronze/ingest_clients.py`, `spark_jobs/silver/transform_clients.py`, `dq/framework.py`), parameterized Airflow DAG skeleton (`dags/medallion_daily_dag.py`), `TODO` skeletons for remaining jobs/DQ rules/reporting views, and `pytest` (**9/9** passing).
- **Out-of-the-Box CI & Security:** `.github/workflows/ci.yml` with `uv`/Ruff linting, `pytest`, OSS Gitleaks (`v8.30.1`), OSS Semgrep, and Trivy (`fs` + `config`), all passing locally.

### Goal for the Next Session
Build a **rough starter scaffold ("hrubý nástřel") of an Antigravity Skills & Plugins Marketplace** tailored for working on `spark-lakehouse-starter`. It should give students:
1. A clean, valid marketplace layout with **1 minimal working reference plugin + 1 reference skill** (demonstrating how plugins, skills, and rules work end-to-end).
2. **Rough `TODO` scaffold plugins & skills** covering the main workflows of this project so students can extend, customize, and evolve them on their own.
3. Reusable **plugin/skill templates**, a **catalog index**, and a **validator script + tests** that verify `plugin.json`, `SKILL.md` frontmatter, and registration configs (`plugins.json` / `skills.json`).

---

## 2. CRITICAL BOUNDARY — Do NOT Solve the Course Assignment Inside Skills!

Skills and rules in this starter marketplace must act as **engineering checklists, diagnostic helpers, and scaffolding**, **never** as pre-built assignment solutions:
- **DO implement:** Valid plugin/skill manifests, **1 minimal working reference skill** (e.g. `stack-doctor` checking Docker Compose health, landing folders, or running `clients` tests), well-structured `TODO` skill stubs for the remaining topics, reusable `plugin-template` / `skill-template` folders, a validator script (`validate_marketplace.py`), and clear student authoring instructions.
- **DO NOT implement:** Solved PySpark code, SQL formulas, or step-by-step copy-paste solutions for `employees` SCD2, `timesheets` deduplication/quarantine, `fx_rates` calendar spine + LOCF, `invoices`/`expenses` FX normalization, `crm_events` (`VIP_CORP_001`) skew mitigation code, `employee_surveys` explode, the 5 Gold marts, full DQ suite, or Streamlit reporting charts.

---

## 3. Antigravity Plugin & Skill Technical Spec (Follow Exactly)

Before authoring files in the next session, load the built-in `agy-customizations` and `plugin` skills to double-check live discovery rules. Key constraints verified against Antigravity's customization loader:

### A. Plugin Directory Layout
Create only subdirectories the plugin actually uses:
```text
plugins/<plugin-dir>/
├── plugin.json             # Required: JSONC manifest
├── README.md               # User-facing documentation (not read by agent)
├── assets/logo.svg         # Optional relative path (.svg/.png/.jpg/.jpeg/.webp)
├── rules/AGENTS.md         # Optional: plain markdown (NO frontmatter); active when plugin is enabled
├── skills/<skill-name>/
│   ├── SKILL.md            # Required: YAML frontmatter (name, description) + markdown workflow
│   ├── scripts/            # Optional helper scripts linked via relative paths
│   ├── references/         # Optional bulky docs for progressive disclosure
│   └── examples/           # Optional non-solution examples
├── agents/<agent>.md       # Optional specialized subagent definitions
├── hooks.json              # Optional: MUST sit at plugin root (not hooks/hooks.json)
└── mcp_config.json         # Optional: MCP server definitions (prefix server names with plugin name)
```

### B. `plugin.json` Allowed Top-Level Fields ONLY
Do **not** invent custom top-level keys (unknown top-level fields are silently discarded by the loader):
- `name` (`string`, lowercase kebab-case; globally unique across all loaded plugins — collisions drop one silently)
- `displayName` (`string`, optional)
- `description` (`string`, 1–2 sentences used for Marketplace search & card UI)
- `version` (`string`, optional semver e.g. `"0.1.0"`)
- `logo` (`string`, optional relative asset path)
- `suggestedPrompts` (`string[]`, optional; **3** starter prompts recommended for UI cards)
- `author` (`string` or `{"name": "...", "url": "https://..."}`, optional)
- `homepage` (`string`, optional `https://...`)
- `repository` (`string` or `{"type": "git", "url": "https://..."}`, optional)
- `disabled` (`boolean`, optional; ships turned off by default if `true`)

### C. `SKILL.md` Frontmatter & Progressive Disclosure
- YAML frontmatter **must** define `name` (lowercase hyphenated identifier) and `description` (third-person trigger description explaining *what* the skill does and *when* the agent should activate it).
- Keep `SKILL.md` concise; place larger checklists/rubric pointers into `references/` and helper diagnostics into `scripts/` linked via relative markdown links (`./scripts/...`).

### D. Team Sharing & Registration (`plugins.json` / `skills.json`)
- Workspace auto-discovery checks `.agents/skills/`, `.agents/plugins/`, and explicit config manifests `.agents/plugins.json` / `.agents/skills.json` using workspace-relative `entries` (each entry directory is scanned **one level deep**) or `inherits`.
- Example `.agents/plugins.json` if plugins live in a subdirectory such as `marketplace/plugins`:
  ```json
  {
    "entries": [
      { "path": "marketplace/plugins" }
    ]
  }
  ```

---

## 4. Proposed Rough Plugin & Skill Scaffold Taxonomy

Keep the initial marketplace small, focused, and easy for students to fork and grow:

1. **`lakehouse-dev-ops`** *(Reference Working Plugin — minimal operational baseline)*
   - `rules/AGENTS.md`: Short starter workspace guidelines (respect `./data/` & `.env` `.gitignore` rules, run Spark/`pytest` in Docker on Windows, enforce `ruff check` + `ruff format --check` before commits).
   - `skills/stack-doctor/SKILL.md` *(complete reference skill)* + `scripts/check_stack.py` or `.sh`: Verifies Docker Compose config, service health, `R2_*` env presence (without printing secret values!), all 10 `./data/landing` folders via `scripts/download_data.py --verify-only`, and runs the `clients` reference `pytest`.
   - `skills/ci-security-triage/SKILL.md` *(`TODO` skeleton)*: Prompts students to build a workflow for triaging Ruff, `pytest`, Gitleaks, Semgrep, and Trivy CI failures locally.

2. **`spark-medallion-coach`** *(`TODO` Skeleton Plugin — disabled or starter scaffold)*
   - `skills/bronze-silver-checklist/SKILL.md` *(`TODO` stub)*: Guides students to encode their own Bronze metadata, Silver quarantine (`dq_reasons`), and 14-day sanity-check verification workflow against `docs/SANITY_CHECKS.md`.
   - `skills/spark-skew-inspector/SKILL.md` *(`TODO` stub)*: Skeleton for capturing Spark History Server (`:18080`) stage/task skew metrics (`VIP_CORP_001`) into `docs/architecture.md` without dictating the join implementation.
   - `skills/scd2-audit/SKILL.md` *(`TODO` stub)*: Skeleton for students to formalize their own SCD2 interval checks (closed vs. half-open) and overlap verification.

3. **`dq-and-airflow-ops`** *(`TODO` Skeleton Plugin)*
   - `skills/airflow-backfill-planner/SKILL.md` *(`TODO` stub)*: Prompts students to write safe backfill & idempotency verification steps across the 14-day slice, 200-day dev window, and 70-day evaluation holdout (`--logical-date`, weekend `fx_rates` awareness).
   - `skills/dq-rule-authoring/SKILL.md` *(`TODO` stub)*: Template workflow for adding new `ERROR`/`WARN` checks in `dq/checks.py` + `dq_audit_results` unit tests.

4. **`lakehouse-reporting-ml`** *(`TODO` Skeleton Plugin)*
   - `skills/gold-kpi-verifier/SKILL.md` *(`TODO` stub)*: Checklist skeleton for cross-checking Gold tables and Streamlit/DuckDB views against `docs/SANITY_CHECKS.md` Section 2 KPI formulas.
   - `skills/leakage-audit/SKILL.md` *(`TODO` stub)*: Checklist skeleton for auditing `gold_employee_churn_features` against target leakage before evaluating on the 70-day holdout.

5. **Templates, Catalog Index & Validation Tooling**
   - `templates/plugin-template/` & `templates/skill-template/`: Copy-ready scaffolds for students creating brand-new plugins/skills.
   - `README.md` (Marketplace catalog table + how students install/enable plugins, extend `TODO` skills, or build their own) and `docs/BUILDING_SKILLS_AND_PLUGINS.md` (short practical guide + exercise ideas).
   - `catalog.json` (lightweight catalog index metadata if building a standalone marketplace repo, clearly separated from `plugin.json`).
   - `scripts/validate_marketplace.py` + `tests/test_marketplace.py`: Validates every `plugin.json` against the exact allowed keys, checks every `SKILL.md` has valid YAML frontmatter (`name` matches directory, non-empty `description`), verifies `suggestedPrompts` <= 3, checks relative `logo`/`scripts/` paths exist, and checks `hooks.json` is at plugin root.

---

## 5. Suggested Milestones for the Next Session

1. **Architecture & Placement Decision:** Ask the user up front whether the marketplace should live:
   - **Option A (Recommended for clean distribution):** In a sibling standalone repo (e.g. `../spark-lakehouse-marketplace`) referenced by students via `.agents/plugins.json` (`entries` / `inherits`) or installed into `~/.gemini/config/plugins/`.
   - **Option B (Monorepo / In-repo scaffold):** Inside `spark-lakehouse-starter` (e.g. `.agents/plugins/` or `marketplace/plugins/` + `.agents/plugins.json`).
2. **Milestone 1 — Marketplace Layout, Templates & Guide:** Create repo/folder structure, `templates/`, `README.md`, and student authoring guide (`docs/BUILDING_SKILLS_AND_PLUGINS.md`).
3. **Milestone 2 — Reference Plugin (`lakehouse-dev-ops`) + `TODO` Plugin Scaffolds:** Implement `lakehouse-dev-ops` (including working `stack-doctor`) and the 3 `TODO` skeleton plugins (`spark-medallion-coach`, `dq-and-airflow-ops`, `lakehouse-reporting-ml`).
4. **Milestone 3 — Validator, Tests & Registration:** Implement `validate_marketplace.py`, `tests/test_marketplace.py`, `.agents/plugins.json` wiring (if in-repo or documented example), and Ruff / `pytest` / Trivy / Gitleaks / Semgrep verification.

---

## 6. First Action for the Next Session

1. Read the built-in skills `agy-customizations` and `plugin`, plus inspect `README.md` and `docs/STUDENT_ASSIGNMENT.md` in `spark-lakehouse-starter`.
2. Ask the user with `ask_question` to confirm:
   - **Placement:** Standalone repository (`../spark-lakehouse-marketplace`) vs. inside `spark-lakehouse-starter` (`.agents/plugins/` or `marketplace/`).
   - **Initial Activation:** Whether `.agents/plugins.json` should auto-enable only `lakehouse-dev-ops` while shipping the `TODO` skeleton plugins `"disabled": true` until students finish them.
   - **Scope:** Confirm the 4 proposed starter plugins or adjust the taxonomy.
3. Propose a brief milestone plan before writing files.
