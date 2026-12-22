"""Unit tests for pure bronze ingestion helpers (no Spark required)."""

from __future__ import annotations

import pytest

from procurex.lakehouse.bronze import (
    BRONZE_OBSERVATION_KEYS,
    BRONZE_OBSERVATION_TABLES,
    ManifestValidationError,
    build_merge_sql,
    extract_record_count,
    manifest_glob,
    parse_manifest_path,
    parse_raw_path,
    raw_glob,
    reconcile_counts,
    validate_manifest,
)

RAW_PAGE_PATH = (
    "s3://procurex-mwm-dev/raw/source=sam_gov/entity=opportunities/"
    "ingest_date=2026-01-01/run_id=run123/page=3.json"
)
MANIFEST_PATH = (
    "s3://procurex-mwm-dev/manifests/source=sam_gov/entity=opportunities/"
    "run_date=2026-01-01/run_id=run123.json"
)


def _manifest() -> dict:
    return {
        "run_id": "run123",
        "source": "sam_gov",
        "entity": "opportunities",
        "ingest_date": "2026-01-01",
        "status": "completed",
        "pages": [
            {"page": 0, "object_uri": "s3://b/raw/p0.json", "record_count": 2, "sha256": "a"},
            {"page": 1, "object_uri": "s3://b/raw/p1.json", "record_count": 3, "sha256": "b"},
        ],
    }


def test_parse_raw_path_handles_s3_uri():
    parts = parse_raw_path(RAW_PAGE_PATH)
    assert parts is not None
    assert (parts.source, parts.entity, parts.ingest_date, parts.run_id, parts.page) == (
        "sam_gov",
        "opportunities",
        "2026-01-01",
        "run123",
        3,
    )


def test_parse_raw_path_handles_volume_path():
    parts = parse_raw_path(
        "/Volumes/procurex/raw/procurex_raw/source=usaspending/entity=transactions/"
        "ingest_date=2026-02-02/run_id=abc/page=10.json"
    )
    assert parts is not None
    assert parts.source == "usaspending"
    assert parts.entity == "transactions"
    assert parts.page == 10


def test_parse_raw_path_returns_none_for_unexpected_layout():
    assert parse_raw_path("s3://bucket/unrelated/file.json") is None


def test_parse_manifest_path_extracts_identity():
    assert parse_manifest_path(MANIFEST_PATH) == (
        "sam_gov",
        "opportunities",
        "2026-01-01",
        "run123",
    )


def test_glob_builders_honour_ingest_date_filter():
    assert raw_glob("s3://b/", "sam_gov", "opportunities", "2026-01-01") == (
        "s3://b/source=sam_gov/entity=opportunities/ingest_date=2026-01-01/*/*.json"
    )
    assert raw_glob("s3://b", "sam_gov", "opportunities") == (
        "s3://b/source=sam_gov/entity=opportunities/*/*/*.json"
    )
    assert manifest_glob("s3://b/manifests") == "s3://b/manifests/source=*/entity=*/run_date=*/*.json"


def test_extract_record_count_supports_both_sam_keys_and_usaspending():
    assert extract_record_count({"opportunitiesData": [1, 2, 3]}, "opportunities") == 3
    assert extract_record_count({"data": [1]}, "opportunities") == 1
    assert extract_record_count({"results": [1, 2]}, "transactions") == 2
    assert extract_record_count({"results": []}, "awards") == 0
    assert extract_record_count({}, "transactions") == 0


def test_extract_record_count_rejects_unknown_entity():
    with pytest.raises(ValueError):
        extract_record_count({"results": []}, "unknown")


def test_validate_manifest_accepts_valid_contract():
    assert validate_manifest(_manifest()) is not None


def test_validate_manifest_rejects_missing_run_id():
    payload = _manifest()
    payload["run_id"] = ""
    with pytest.raises(ManifestValidationError):
        validate_manifest(payload)


def test_validate_manifest_rejects_non_integer_page_count():
    payload = _manifest()
    payload["pages"][0]["record_count"] = "2"
    with pytest.raises(ManifestValidationError):
        validate_manifest(payload)


def test_reconcile_counts_marks_matches_mismatches_and_missing_pages():
    rows = reconcile_counts(_manifest(), {0: 2, 1: 4, 2: 1})
    by_page = {row.page: row for row in rows}
    assert by_page[0].status == "match"
    assert by_page[1].status == "mismatch"
    assert by_page[1].manifest_records == 3
    assert by_page[1].raw_records == 4
    assert by_page[2].status == "mismatch"
    assert by_page[2].manifest_records is None
    assert by_page[2].raw_records == 1


def test_observation_table_mapping_covers_supported_entities():
    assert BRONZE_OBSERVATION_TABLES[("sam_gov", "opportunities")] == "bronze.sam_opportunity_observation"
    assert BRONZE_OBSERVATION_TABLES[("usaspending", "awards")] == "bronze.usaspending_award_observation"
    assert BRONZE_OBSERVATION_TABLES[("usaspending", "transactions")] == "bronze.usaspending_transaction_observation"
    assert set(BRONZE_OBSERVATION_TABLES) == set(BRONZE_OBSERVATION_KEYS)


def test_observation_keys_are_observation_grain():
    assert "payload_hash" in BRONZE_OBSERVATION_KEYS[("sam_gov", "opportunities")]
    assert "notice_id" in BRONZE_OBSERVATION_KEYS[("sam_gov", "opportunities")]
    assert "award_id" in BRONZE_OBSERVATION_KEYS[("usaspending", "awards")]
    assert "row_fingerprint" in BRONZE_OBSERVATION_KEYS[("usaspending", "transactions")]


def test_build_merge_sql_uses_keys_and_quotes_target():
    sql = build_merge_sql(
        "procurex.bronze.sam_opportunity_observation",
        "_staging_bronze_obs",
        ("source", "run_id", "page", "notice_id", "payload_hash", "payload_json"),
        ("source", "run_id", "page", "notice_id", "payload_hash"),
    )
    assert "MERGE INTO `procurex`.`bronze`.`sam_opportunity_observation` AS t" in sql
    assert "USING _staging_bronze_obs AS s" in sql
    assert "t.`source` <=> s.`source`" in sql
    assert "t.`payload_hash` <=> s.`payload_hash`" in sql
    assert "t.`payload_json` = s.`payload_json`" in sql
    assert "t.`source` = s.`source`\n" not in sql.split("WHEN MATCHED")[1]


def test_build_merge_sql_rejects_missing_non_key_columns():
    with pytest.raises(ValueError):
        build_merge_sql("t", "s", ("source",), ("source",))
