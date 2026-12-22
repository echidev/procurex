# Architecture

## Purpose
Portfolio procurement-intelligence lakehouse (SAM.gov + USAspending) focused on source-traceable ingestion, deterministic transforms, and auditable matching. Not a production SLA system.

## Time semantics
- All API `window_start` / `window_end` bounds and the `ingest_date` partition use UTC (see `src/procurex/core/_util.py`).
- A local Jakarta run at 23:30 WIB (UTC+7) still falls on the previous UTC date; use UTC when comparing partitions or scheduling runs.

## Current implementation (evidence in repo)
- **Ingest (Python CLI):** `src/procurex/cli/ingest_sam.py`, `src/procurex/cli/ingest_usaspending.py`, orchestrated by `src/procurex/pipelines/ingest.py` (retry, rolling windows, checkpoints, manifests, S3 request budget).
- **Raw landing (S3):** immutable JSON pages + manifests/checkpoints/quarantine (`src/procurex/storage/s3.py`, `checkpoints.py`, `manifests.py`, `request_budget.py`).
- **Bronze (Databricks notebook):** `notebooks/bronze_ingest.py` lands observation rows to Delta, mirrors manifests, writes `ops.bronze_reconciliation`.
- **Silver/Gold/Quality (dbt):** `dbt/models/silver|gold|quality` built as Databricks job dbt tasks after Bronze.
- **Orchestration (Databricks Asset Bundle):** `databricks.yml` + `resources/procurex_jobs.yml` define job `procurex-lakehouse`: `bronze_ingest -> dbt_seed -> dbt_silver -> dbt_gold -> dbt_quality` (serverless, `PAUSED` schedule, `warehouse_id` var).
- **CI/CD:** `.github/workflows/ci.yml` runs ruff/mypy/pytest, dbt parse, bundle validate (when secrets exist), secret scan. `.github/workflows/databricks-deploy.yml` validates auth, validates bundle, deploys `--target prod`.

## Planned / not built (intentional)
- Terraform/IaC, Lambda/EventBridge scheduler, SSM automation, private networking, alerting/SLO stack: **not implemented**. Reason: avoid infra/cost drift for a portfolio project; prove data correctness first.
- DynamoDB budget lock: **not used**. S3 conditional-write budget ledger is best-effort and acceptable for sequential low-volume runs; add DynamoDB only if multi-writer concurrency becomes real.
- Schedule is `PAUSED`; live run evidence requires Databricks secrets/warehouse and manual trigger.

## Key decisions
- **S3-only budget ledger:** simple, no extra infra; atomic enough for single-writer sequential ingest.
- **dbt tasks inside one Databricks job:** one deploy/run/monitoring unit; dbt never runs before Bronze.
- **OAuth service principal preferred:** GitHub Actions/Databricks auth uses SP client id/secret when present; PAT fallback only.
- **Docs kept small and factual:** only architecture/data-model/operations published; planning drafts archived locally.

## Security & data boundaries
- No secrets in repo; `.env.example` is template only. Local secrets via `$HOME/.config/procurex/secrets.env` (`.envrc`), CI/CD via GitHub Secrets.
- SAM key never logged; raw payloads preserved; malformed records quarantined.
- Raw/manifest/checkpoint objects are immutable by run/page; curated layers are reproducible from Bronze + dbt.
