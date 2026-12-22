# Operations

## Prerequisites
- Python/uv, AWS credentials for S3, Databricks workspace + SQL warehouse, SAM API key.
- Local secrets: `$HOME/.config/procurex/secrets.env` loaded by `.envrc` (never committed). Template: `.env.example`.

## Environment (names only)
- SAM/AWS: `SAM_API_KEY`, `AWS_DEFAULT_REGION`, `S3_BUCKET`, `SAM_REQUEST_DELAY_SECONDS`, `SAM_MAX_REQUESTS_PER_RUN`, `SAM_DAILY_REQUEST_BUDGET`, `SAM_MAX_RETRY_WAIT_SECONDS`.
- Databricks: `DATABRICKS_HOST`, `DATABRICKS_HTTP_PATH`, `DATABRICKS_WAREHOUSE_ID`, `DATABRICKS_CATALOG`, `DATABRICKS_AUTH_TYPE` (`oauth` preferred), `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`, `DATABRICKS_TOKEN` (fallback).
- GitHub Actions secrets: same Databricks names above (SP preferred; token fallback).

## Local commands
```bash
uv sync --group dev
uv run ruff check src scripts tests
uv run mypy
uv run python -m pytest -q -p no:cacheprovider
cp dbt/profiles.yml.example dbt/profiles.yml
uv run --with dbt-databricks dbt parse --project-dir dbt --profiles-dir dbt
uv run python scripts/preflight/main.py --target all --format json
uv run procurex ingest sam --mode initial --window-start 2026-01-01 --window-end 2026-12-31 --rolling
uv run procurex ingest usaspending --entity transactions --mode initial --window-start 2025-10-01 --window-end 2026-12-31 --rolling
databricks bundle validate --strict --target dev
databricks bundle deploy --target prod --var warehouse_id=<warehouse_id>
```

## CI/CD
- CI (`.github/workflows/ci.yml`): ruff, mypy, pytest, dbt parse (safe placeholder when secrets absent), bundle validate when Databricks secrets exist, secret scan.
- CD (`.github/workflows/databricks-deploy.yml`): validates auth, validates/deploys bundle to prod. Uses OAuth SP when `DATABRICKS_CLIENT_ID/SECRET` set; PAT fallback.

## Run & recovery
- Job `procurex-lakehouse` runs Bronze then dbt seed/silver/gold/quality. Schedule is `PAUSED` by default.
- Reruns are idempotent by request fingerprint/observation keys. Use `--resume` for interrupted runs.
- Malformed JSON -> quarantined; check manifest/checkpoint and `ops.bronze_reconciliation`/`quality.*` tables.
- S3 request-budget ledger is best-effort conditional-write (no DynamoDB); suitable for sequential runs.
