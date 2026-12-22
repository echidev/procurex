# PROCUREX dbt project

Silver, Gold, and Quality are dbt models/tests against Bronze observation
tables. Bronze ingestion remains a PySpark notebook (`notebooks/bronze_ingest.py`).

## Layering

```
dbt/models/
  sources.yml            Bronze observation + ops reconciliation sources
  silver/                Normalized source entities (incremental, merge)
    opportunity_snapshot.sql                current state per notice_id
    opportunity_snapshot_history.sql        observed versions per (notice_id, observed_at)
    contract_transaction.sql                atomic NAICS/PSC; no lineage columns
    contract_award.sql                      latest per generated_internal_id; clean recipient fields; atomic NAICS/PSC+category; no award_type (source gap)
    supplier_identity.sql                   PK supplier_key only (no duplicated uei)
    supplier_name_alias.sql                 3NF child: name aliases
    supplier_source.sql                     3NF child: logical source systems
    agency_identity.sql                     PK agency_key
    agency_source.sql                       3NF child: logical source systems
    procurement_opportunity_award_match.sql typed evidence columns, PK match_key
  gold/                  Analyst-facing facts, dimensions, and marts
    fact_opportunity_snapshot.sql
    fact_contract_transaction.sql
    dim_supplier.sql
    dim_agency.sql
    bridge_opportunity_award_match.sql
    mart_supplier_360.sql
    mart_agency_pipeline.sql
    mart_contract_modification_ledger.sql
  quality/               Data-quality rule results, failed records, drift
    rule_results.sql
    failed_records.sql
    schema_drift.sql
```

Silver writes to the `silver` schema, Gold to `gold`, Quality to `quality`
(controlled by `generate_schema_name` in `macros/utils.sql`).

## Run locally (parse/compile only; credentials via env)

```bash
cd dbt
dbt deps
cp profiles.yml.example profiles.yml  # fill via env, never commit secrets
dbt parse
dbt compile
```

## Run on Databricks

Run dbt after `bronze_ingest` lands observation tables:

```bash
cd dbt
dbt run --select silver
dbt test --select silver
dbt run --select gold
dbt run --select quality
dbt test
```

The bundle job `procurex_lakehouse` runs dbt as sequential tasks after
`bronze_ingest`: `dbt_seed -> dbt_silver -> dbt_gold -> dbt_quality`.
dbt is the source of truth for Silver/Gold/Quality.

## Quality gates

- `dbt parse` / `dbt compile` must succeed.
- `dbt test` runs schema tests declared in each layer's `schema.yml`.
- `quality.rule_results` records run-time checks; `quality.failed_records`
  summarizes failed checks; `quality.schema_drift` snapshots Bronze/Silver
  columns.

## Silver contract

- No raw ingestion lineage columns in Silver/Gold (`payload_hash`, `object_uri`, `source_run_id`/`run_id`, `ingest_date`, `page`, raw payload). Ingestion lineage remains in Bronze and `ops.bronze_reconciliation`.
- Atomic columns only: NAICS/PSC stored as `*_code` + `*_description`; no JSON/dictionary columns in Silver business tables.
- Keys (logical PK): 
  - `opportunity_snapshot.notice_id`
  - `opportunity_snapshot_history.(notice_id, observed_at)`
  - `contract_transaction.transaction_fingerprint` (Gold transaction key; `generated_internal_id` is stable award key, `internal_id` informational only)
  - `contract_award.generated_internal_id` (`award_id` raw attribute in Silver; Gold uses canonicalized award identifiers; `award_id` not unique)
  - `supplier_identity.supplier_key` (Gold formal join key; `supplier_key_clean`/`supplier_name_key` are descriptive attributes)
  - `supplier_name_alias.(supplier_key, supplier_name)`
  - `supplier_source.(supplier_key, source_system)`
  - `agency_identity.agency_key`
  - `agency_source.(agency_key, source_system)`
  - `procurement_opportunity_award_match.match_key`
- `contract_award.award_type` removed: the USAspending award search response does not provide it.
- SAM `award.awardee` has no `ueiSAM`; `awardee_uei` is not materialized. `awardee_name`, city/state/country/zip come from `award.awardee.name` and `award.awardee.location`.
- Gold bridge exposes canonical award identifiers only (`sam_award_number`, `award_id`, `generated_internal_id`); raw award numbers stay in Silver/Bronze.
- Human match review state is SCD/workflow data. `dbt/seeds/match_reviews.csv` is the user-maintained review source (schema seed, initially empty) and is joined into Gold bridge as `review_status` (`pending_review` default when no review row exists) so dbt rebuilds do not overwrite decisions.
