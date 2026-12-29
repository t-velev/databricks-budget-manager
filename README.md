# Databricks Budget Manager: Lakehouse ELT Pipeline

## Project Objective

This is the **Databricks Lakehouse evolution** of my personal budgeting pipeline - my third portfolio project after my [local Notion Budget Manager](https://github.com/t-velev/budget-manager) (Docker Compose, PostgreSQL, dbt, Airflow) and its [AWS Serverless Data Lakehouse](https://github.com/t-velev/budget-manager-in-aws) successor (Lambda, S3, RDS, Step Functions, ECS Fargate, Terraform).

Built between **June and December 2026** on **Databricks Free Edition** (under 10,000 slowly growing rows), the goal was to learn a modern **Medallion Architecture** from the ground up - using **Unity Catalog**, **Auto Loader**, **Lakeflow Spark Declarative Pipelines**, **Auto CDC**, and **Databricks Asset Bundles** - while keeping the architecture right-sized for a personal project rather than adding enterprise machinery it doesn't need.

## Tech Stack

*   **Source:** Notion REST API
*   **Storage & Governance:** Amazon S3 + Databricks Unity Catalog (External Volumes & Managed Tables)
*   **Ingestion & Processing:** Python (`requests`, `pandas`, `pendulum`), PySpark, Databricks Auto Loader
*   **Declarative Pipelines:** Lakeflow Spark Declarative Pipelines (`pyspark.pipelines`) & Auto CDC (SCD Type 1 & Type 2)
*   **Compute & Serving:** Databricks Free Edition (Serverless Compute & SQL Warehouse)
*   **Orchestration & Packaging:** Databricks Asset Bundles (`databricks.yml`), Databricks Jobs, Python wheel (`pyproject.toml`)
*   **Testing & CI:** `pytest`, GitHub Actions
*   **Quality & Security:** `pre-commit`, `gitleaks`, Databricks Secrets
*   **Dev Environment:** VS Code Dev Containers, Python `3.12`, Git (feature branching)
*   **AI Mentorship & Review:** Google Gemini (Web & Antigravity VS Code extension) and Claude (Web) - see [How I Used AI in This Project](#how-i-used-ai-in-this-project)

## Architecture Overview

![Databricks_Budget_Manager_Architecture](./docs/databricks_budget_manager_architecture.jpeg)

The pipeline runs as a single Databricks Job (`JOB_BUDGET_MANAGER`) defined in `databricks.yml`:

1. **Extract (`pipelines/raw_*.py` + `src/ntn_utils.py`):** Pulls incremental updates and full-ID audit snapshots from 7 Notion databases (`account`, `category`, `year`, `month`, `subcategory`, `budget`, `transaction`). Writes timestamped CSVs into an S3-backed Unity Catalog Volume under `raw/`, `audit/`, `deleted/`, and `revived/`. Small independent tables run in two parallel pairs (`account`/`category`, `year`/`month`), while the heavier tables stay chained sequentially to respect Notion's 3 req/sec rate limit.
2. **Bronze (`src/core.py`, `pipelines/load_*.py`):** Auto Loader (`cloudFiles`) incrementally ingests CSVs into Unity Catalog Bronze tables with explicit schemas and `multiLine`/`escape` CSV handling.
3. **Silver (`src/core.py`, `pipelines/create_quarantined_table.py`):** Truncates timestamps to seconds, validates rows against declarative SQL data-quality expectations (null-safe via `coalesce`), routes failing rows to `silver.quarantined_records`, and appends healthy rows plus validated delete events into Silver streaming tables.
4. **Gold (`pipelines/dim_*.py`, `pipelines/fact_*.py`, `pipelines/*.sql`):** Auto CDC flows build SCD Type 2 dimensions (with identity surrogate keys) and SCD Type 1 facts (with temporal point-in-time dimension lookups). SQL Warehouse tasks then create reporting views (`*_REP`) and One Big Table views (`*_OBT`) on top.

## Key Technical Challenges & Learnings

### Learning Databricks & Lakeflow from the Ground Up
Databricks and Lakeflow were completely new to me. I first approached them as "dbt on a different database," starting with one notebook per layer and entity using `availableNow=True` - which quickly turned into messy notebook metadata in Git and `ModuleNotFoundError` when importing shared helpers from `src/`.

After pivoting through Jupytext and packaging `src/` as a wheel, I switched fully to plain Python files with Spark Declarative Pipelines and Auto CDC, developing everything from VS Code via Databricks Connect while also getting comfortable with the Databricks Web UI. I also made two deliberate simplicity calls: keeping custom Python extraction over the managed Lakeflow Notion connector (so raw data stays portable in S3 CSVs and my existing rate-limit/audit logic stays intact), and keeping explicit per-entity files over config-driven generation for clarity.

### Ghost Records: Hard Deletes & Revived Entities
Notion is a productivity app, not a CDC-friendly source system: it has no deleted-records endpoint, and deleting rows directly from Bronze breaks streaming reads and lets rebuilds resurrect old rows.

Each extraction run now takes a lightweight second snapshot of all live IDs. A single-pass Spark SQL query (`get_ntn_deleted_and_revived_ids`) compares those IDs against Bronze and `bronze.notion_deleted` to flag both **deleted** and **revived** records as append-only events. Getting that right uncovered a chain of subtle edge cases:
*   A `NULL` sequence value made deletes land as empty rows - delete events now carry their detection timestamp.
*   Restoring a page from trash keeps its old `last_edited_time`, so incremental filters skipped it - revived IDs are now fetched individually via the Pages API and merged into `raw/` (and archived in `revived/`).
*   A page restored and then edited showed up as both new and revived - batches are deduplicated before writing.
*   Records quarantined on first load still emitted deletes, producing `NULL` tombstones - a `left_semi` join now forwards deletes only when a healthy version exists (`deleted_records.load_date >= healthy_records.load_date`).
*   An empty ID audit is skipped instead of wiping everything, and a guardrail aborts the run if more than 5 records **and** over 30% of live IDs appear deleted at once.

### Which Clock to Trust? (Processing Order vs. Business Validity)
SCD Type 2 depends on reliable event ordering. I originally switched dimensions from `load_date` to `last_edited_time`, only to discover that Notion controls that field: copying databases years earlier had reset it on every row, and restoring a deleted page does not update it - causing a restored record to sort *before* its own deletion and stay closed.

I moved ordering back to `load_date` (written once per extraction run), reset initial-load timestamps to `1990-01-01`, and separated **processing order** from **business validity**: `with_effective_dates()` (and the `*_REP` views) backdate each record's first SCD2 version to `1990-01-01` and leave the current version open to `9999-12-31`. Facts join on that half-open range, and anything unmatched maps to `-1` / `'NA'` so `INNER JOIN`s in `*_OBT` views never drop facts.

### Centralizing the Quarantine Table
Initially, every source table had its own separate quarantine table, and quarantined rows didn't explain *why* they failed. Consolidating them into a single table turned out to be surprisingly tricky in Lakeflow: defining the shared table inside a reused helper registered it multiple times, and splitting the table definition and append flows across separate files triggered `"no query defined"` errors.

After ruling out file order, module placement, and stale wheels, I landed on one dedicated file (`pipelines/create_quarantined_table.py`) that owns `silver.quarantined_records` and registers an append flow per source in a loop. Each row stores `failed_rules ARRAY<STRING>` and a JSON snapshot (`failed_record`, keeping `NULL` fields via `ignoreNullFields: 'false'`), serialized only *after* filtering so healthy rows pay nothing for it.

### Rebuilding Facts & Avoiding Silent Data Bugs
Early fact pipelines joined Silver against Bronze subcategories - so any subcategory edit multiplied fact rows. Rebuilding them to resolve category and account through SCD2 `dim_subcategory` as of the fact's date and feed an SCD1 Auto CDC flow eliminated duplicates without full Gold rewrites (with the intentional trade-off that keys are fixed at processing time).

Along the way, I also tracked down several quiet bugs that don't crash a pipeline:

| What went wrong | Why | Fix |
| :--- | :--- | :--- |
| Shifted columns & unexpected `NULL`s | Newlines and doubled quotes in CSV fields | `multiLine` and `escape` options in Auto Loader |
| Titles cut off mid-sentence | Notion splits formatted text into segments | Join every `plain_text` segment |
| Imprecise money values | `FLOAT` amounts | `DECIMAL(18, 2)` across all layers |
| Rows silently disappearing | SQL rules returning `NULL` were neither passed nor quarantined | `~sf.coalesce(sf.expr(sql_expr), sf.lit(False))` |
| Edits that could be missed | Notion rounds `last_edited_time` to the minute | Truncate filter timestamp to the minute with `on_or_after` |

### API Resilience, Bundles, Testing & CI
*   **Notion API hygiene:** Both database queries and revived-page lookups pin `Notion-Version: 2022-06-28`, drop lazy Rollup fields in favor of warehouse joins, page `subcategory` in smaller batches (`25` vs. `100`), pause `0.5s` between pages, and retry `429`, `502`, `503`, `504`, and network errors up to 3 times with a 20-second backoff.
*   **Parameterized bundle:** Catalog names, S3 paths, Notion DB IDs, and the SQL warehouse (`lookup`) are parameterized in `databricks.yml`, keeping secrets in Databricks Secrets and workspace-specific overrides git-ignored.
*   **Automated tests & CI:** `tests/` separates fast mocked unit tests (covering `src/`, `raw_*` mappers/schemas, and pipeline definitions) from `@pytest.mark.databricks` Spark tests using in-memory DataFrames and temporary views via Databricks Connect serverless. GitHub Actions (`.github/workflows/ci.yaml`) runs `pre-commit`, full-history `gitleaks`, and unit tests on every push, and runs `databricks bundle validate -t dev` + Spark tests on pull requests to `main`.

## How I Used AI in This Project

Throughout this project I used **Google Gemini** (Web and the **Antigravity** VS Code extension) and **Claude** (Web) - intentionally treating them as experienced senior data engineers and code reviewers rather than code generators:

*   **Learning first, code second:** Even when an agent pointed out what needed to be done, I tried to figure out and write the solution myself first. I only asked for a complete answer when I was genuinely stuck, and even then I made sure to understand how it worked instead of blindly copy-pasting.
*   **The test-suite exception:** All automated tests in `tests/` were written by AI so they could be built faster, since writing test boilerplate wasn't my main learning priority here (I wrote all the tests in my AWS budget manager project). Even so, they went in one file at a time, and I personally reviewed and walked through every test file before moving on to the next.
*   **Learning agentic workflows inside VS Code:** I installed the Antigravity extension fairly late in the project (around the 60% mark), which gave me hands-on practice working with coding agents in a real repository. For the first time, I learned how to write and maintain an `AGENTS.md` instructions file (including a dedicated skill for keeping it up to date), enforce human-in-the-loop approval rules (no editing files or running commands without my permission), and define strict off-limits rules so agents can never read secrets or local config files.

## Lakehouse Data Structure

Unity Catalog is organized into three medallion schemas:

*   **`bronze`:** Auto Loader streaming tables for the 7 Notion entities, plus:
    *   `notion_deleted` - append-only delete events consumed by Silver append flows.
    *   `notion_audit_ids` - full-ID audit snapshots kept for archiving and manual inspection.
*   **`silver`:**
    *   7 cleansed streaming tables (timestamps truncated to seconds, `is_deleted` flag appended).
    *   `quarantined_records` - rows failing Silver expectations with `failed_rules` and full JSON payload.
*   **`gold`:**
    *   **SCD Type 2 Dimensions:** `dim_account`, `dim_category`, `dim_subcategory`, `dim_month`, `dim_year` (identity `*_dk` keys, `track_history_except_column_list` excluding metadata columns).
    *   **SCD Type 1 Facts:** `fact_transaction` (transactional, daily grain) and `fact_budget` (periodic snapshot anchored to `period_end`, nullable `budget_amount` for unbudgeted periods).
    *   **Reporting Views (`*_REP`):** Thin views over each Gold table; dimension views add `1990-01-01`–`9999-12-31` SCD2 windows and the `-1` / `'NA'` unknown member row.
    *   **Analytics Views (`*_OBT`):** `FACT_TRANSACTION_OBT` and `FACT_BUDGET_OBT`, joining facts to their reporting dimensions for convenient ad-hoc querying.

## Repository Layout

*   `databricks.yml` - Databricks Asset Bundle definition (job DAG, pipeline, variables, targets, wheel artifact).
*   `src/` - Shared utilities packaged as a wheel (`ntn_utils.py`, `core.py`, `cli_parser.py`).
*   `pipelines/` - Extraction scripts (`raw_*.py`), declarative Bronze/Silver/Gold definitions (`dim_*.py`, `fact_*.py`, `load_*.py`, `create_quarantined_table.py`), and Gold SQL views (`*_rep.sql`, `*_obt.sql`).
*   `tests/` - Mocked unit tests and `@pytest.mark.databricks` Spark tests covering `src/` and `pipelines/`.
*   `.github/workflows/ci.yaml` - GitHub Actions CI workflow.
*   `AGENTS.md` / `.agents/` - Instructions, permission boundaries, and maintenance skill for coding agents.
*   `pyproject.toml` / `requirements.txt` - Wheel build, `pytest`, and dependency configuration.
*   `.pre-commit-config.yaml` - `trailing-whitespace` and `gitleaks` hooks.
*   `notebooks/` - Ad-hoc exploration notebooks (not part of the pipeline).

## How to Run

This is a personal project backed by my private Notion budgeting databases and private cloud/Databricks environment. While the code is public as a portfolio piece, it is intentionally **not** packaged with download, setup, or execution instructions for others to run.

## Known Limitations & Planned Next Steps

*   **Separate `dev` and `prod` environments:** Only a `dev` bundle target (with the schedule paused) exists today. Next up is adding an isolated `prod` target (`mode: production`, separate catalog/S3 path, scheduled runs, and GitHub Actions promotion from `main`).
*   **Replace `dim_month` and `dim_year` with `dim_date`:** The `month` and `year` tables exist purely to make analysis easier inside Notion, not because they belong in a dimensional model. Once I introduce a proper `dim_date` dimension and wire it into the fact tables, `dim_month` and `dim_year` can be dropped.
*   **Tableau Public dashboards:** I'd like to connect this project to Tableau Public for personal visualizations and dashboards. Since I'm using the free tiers of both Databricks and Tableau, I still need to research whether that integration is actually possible.
*   **Scale trade-offs:** Pulling all IDs on every run works smoothly for thousands of rows, though it would hit Notion API rate limits at enterprise scale. Similarly, `multiLine` CSV files aren't splittable across executors - at much larger volumes I would switch the landing format to Parquet or smaller split files.
*   **Static dimension lookups in streaming Gold facts:** Facts currently join Silver streams against static `dp.read()` snapshots of SCD2 dimensions, so retroactive dimension changes require a `full_refresh` unless migrated to materialized views later.
*   **Possible future refactors:** Consolidating the 7 extraction tasks into a single runner, moving the 7 `raw_*.py` scripts to a config-driven registry, and wrapping Notion HTTP calls/retries in a shared `NotionClient` class.
