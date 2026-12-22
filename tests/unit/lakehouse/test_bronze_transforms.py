"""Spark-backed tests for bronze ingestion transforms.

These tests require a working local PySpark + JVM. They are skipped when Spark
cannot start so the pure-helper suite still provides signal. Delta MERGE itself
is verified on Databricks, not locally, because the ``delta-spark`` runtime
extension is not part of this project's local dependencies.
"""

from __future__ import annotations

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from procurex.lakehouse.bronze import build_reconciliation, raw_record_counts


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    warehouse = tmp_path_factory.mktemp("warehouse")
    try:
        session = (
            SparkSession.builder.master("local[1]")
            .appName("procurex-bronze-tests")
            .config("spark.sql.warehouse.dir", str(warehouse))
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    except Exception as exc:  # pragma: no cover - environment dependent
        pytest.skip(f"Spark session unavailable: {exc}")
    yield session
    session.stop()


def test_raw_record_counts_counts_observation_rows(spark):
    observations = spark.createDataFrame(
        [
            ("sam_gov", "opportunities", "2026-01-01", "run123", 0, "n1"),
            ("sam_gov", "opportunities", "2026-01-01", "run123", 0, "n2"),
            ("usaspending", "transactions", "2026-01-01", "run123", 0, "fp1"),
        ],
        "source string, entity string, ingest_date string, run_id string, page int, row_id string",
    )
    counts = raw_record_counts(observations)
    by_entity = {row["entity"]: row["raw_records"] for row in counts.collect()}
    assert by_entity == {"opportunities": 2, "transactions": 1}


def test_build_reconciliation_marks_match_and_mismatch(spark):
    manifest_pages = spark.createDataFrame(
        [
            ("sam_gov", "opportunities", "2026-01-01", "run123", 0, "s3://b/p0.json", 2),
            ("sam_gov", "opportunities", "2026-01-01", "run123", 1, "s3://b/p1.json", 3),
        ],
        "source string, entity string, ingest_date string, run_id string, page int, object_uri string, manifest_records int",
    )
    raw_counts = spark.createDataFrame(
        [
            ("sam_gov", "opportunities", "2026-01-01", "run123", 0, 2),
            ("sam_gov", "opportunities", "2026-01-01", "run123", 1, 4),
        ],
        "source string, entity string, ingest_date string, run_id string, page int, raw_records int",
    )

    rows = {row["page"]: row for row in build_reconciliation(raw_counts, manifest_pages).collect()}
    assert rows[0]["status"] == "match"
    assert rows[1]["status"] == "mismatch"

    statuses = build_reconciliation(raw_counts, manifest_pages).select(F.col("status")).distinct().collect()
    assert {row["status"] for row in statuses} == {"match", "mismatch"}
