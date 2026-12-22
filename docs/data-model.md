# Data Model

## Layers
- **Raw (S3):** `raw/source=<source>/entity=<entity>/ingest_date=<date>/run_id=<id>/page=<n>.json`; manifests under `manifests/...`; malformed pages under `quarantine/...`.
- **Bronze (Delta):** `bronze.sam_opportunity_observation`, `bronze.usaspending_award_observation`, `bronze.usaspending_transaction_observation`, `bronze.ingestion_run_manifest` (+ `ops.bronze_reconciliation`). Observation grain; payload preserved as `payload_json` + `payload_hash`; lineage columns retained.
- **Silver (dbt, incremental):** `opportunity_snapshot` (current by notice), `opportunity_snapshot_history`, `contract_award`, `contract_transaction`, `supplier_identity/name_alias/source`, `agency_identity/source`, `procurement_opportunity_award_match`.
- **Gold (dbt tables):** `fact_opportunity_snapshot`, `fact_contract_transaction`, `dim_supplier`, `dim_agency`, `dim_psc`, `bridge_opportunity_award_match`, `mart_supplier_360`, `mart_agency_pipeline`, `mart_contract_modification_ledger`.
- **Quality (dbt):** `quality.rule_results`, `quality.failed_records`, `quality.schema_drift`.

## Keys and matching
- SAM current/history keyed by `notice_id` (`observed_at` for history).
- USAspending transaction keyed by `transaction_fingerprint`; award keyed by `generated_internal_id` (`award_id` kept as attribute, not unique).
- Match (`procurement_opportunity_award_match`): deterministic `exact/candidate/conflict/unmatched/not_applicable` with evidence fields (`same_awarding_agency`, `same_date`, `agency_conflict`, `date_conflict`, `date_distance_days`, `award_identity_variants`, `uei_variants`). `match_reviews` seed carries human review state.

## Quality/reconciliation
- `ops.bronze_reconciliation`: manifest record_count vs landed observation count per page.
- `quality.rule_results`: critical/high/medium checks (null/unique keys, UEI format, manifest observability fields, reconciliation, schema/payload drift signals). Failed checks surface in `failed_records`.
- Malformed source JSON is quarantined and recorded with `parse_error`; ingest remains idempotent by canonical request fingerprint.

## Lineage rule
Raw lineage (`run_id`, `ingest_date`, object URI, payload hash/json) stays in Bronze/ops. Silver/Gold expose business keys and normalized fields; no secret values.
