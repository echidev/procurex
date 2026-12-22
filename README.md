# PROCUREX

Portfolio procurement-intelligence lakehouse: ingest SAM.gov/USAspending API data to S3, land Bronze observations in Databricks, transform to Silver/Gold/Quality with dbt.

```mermaid
flowchart LR
    SAM[SAM.gov API] --> CLI[procurex CLI ingest]
    USA[USAspending API] --> CLI
    CLI --> RAW[(S3 raw JSON\nmanifests/checkpoints/quarantine)]
    RAW --> BR[Bronze Delta notebook]
    BR --> SIL[Silver dbt incremental]
    SIL --> GOLD[Gold dbt facts/marts]
    SIL --> QUAL[Quality dbt checks]
    GOLD --> BI[BI / SQL]
```

## What is implemented
- Python CLI ingest (`procurex ingest sam|usaspending`) with retry, rolling windows, checkpoints/manifests, S3 request-budget guard.
- Bronze Delta notebook (`notebooks/bronze_ingest.py`) with manifest mirror + reconciliation.
- dbt Silver/Gold/Quality models (`dbt/models/`).
- Databricks Asset Bundle job `procurex-lakehouse`: `bronze_ingest -> dbt_seed -> dbt_silver -> dbt_gold -> dbt_quality` (schedule paused).
- CI: ruff, mypy, pytest, dbt parse, bundle validate (when secrets present), secret scan. CD: bundle validate/deploy.

## Evidence (local)
- `uv run ruff check src scripts tests` PASS
- `uv run mypy` PASS
- `uv run python -m pytest -q` PASS (88 passed, 2 skipped; Spark tests skip without local JVM)
- `databricks bundle validate --strict --target dev/prod` PASS

Live Databricks/S3/OIDC runs require configured secrets and are not claimed here.

## Quick start
```bash
uv sync --group dev
uv run python scripts/preflight/main.py --target all --format json
uv run procurex ingest sam --mode initial --window-start 2026-01-01 --window-end 2026-12-31 --rolling
uv run procurex ingest usaspending --entity transactions --mode initial --window-start 2025-10-01 --window-end 2026-12-31 --rolling
databricks bundle validate --strict --target dev
```

## Docs
- `docs/architecture.md` - architecture, decisions, scope/status.
- `docs/data-model.md` - Bronze/Silver/Gold/Quality model and checks.
- `docs/operations.md` - config, commands, CI/CD, recovery.
- `dbt/README.md` - dbt project details.

No secrets in repo. Use `.env.example` + local secret file/GitHub Secrets.
