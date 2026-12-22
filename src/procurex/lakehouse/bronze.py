"""Bronze ingestion helpers for PROCUREX raw S3 objects.

Reusable logic behind ``notebooks/bronze_ingest.py``. Pure helpers are
importable without Spark and unit-tested locally. Spark helpers use DataFrame
APIs and avoid driver-side collection of raw payloads.

Raw pages are immutable objects written by the ingest pipeline under a
partitioned key layout. Bronze explodes each page into observation rows (one row
per source record) and preserves the record payload as ``payload_json`` with a
deterministic ``payload_hash``. Re-runs are idempotent through a Delta MERGE on
the observation natural key.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

ENTITY_TYPES: tuple[tuple[str, str], ...] = (
    ("sam_gov", "opportunities"),
    ("usaspending", "transactions"),
    ("usaspending", "awards"),
)

BRONZE_OBSERVATION_TABLES: dict[tuple[str, str], str] = {
    ("sam_gov", "opportunities"): "bronze.sam_opportunity_observation",
    ("usaspending", "awards"): "bronze.usaspending_award_observation",
    ("usaspending", "transactions"): "bronze.usaspending_transaction_observation",
}

BRONZE_OBSERVATION_KEYS: dict[tuple[str, str], tuple[str, ...]] = {
    ("sam_gov", "opportunities"): ("source", "run_id", "page", "notice_id", "payload_hash"),
    ("usaspending", "awards"): ("source", "run_id", "page", "award_id", "payload_hash"),
    ("usaspending", "transactions"): ("source", "run_id", "page", "row_fingerprint", "payload_hash"),
}

BRONZE_COMMON_COLUMNS: tuple[str, ...] = (
    "source",
    "entity",
    "run_id",
    "ingest_date",
    "page",
    "object_uri",
    "payload_hash",
    "payload_json",
    "input_file",
    "ingested_at",
)

RECONCILIATION_COLUMNS: tuple[str, ...] = (
    "source",
    "entity",
    "ingest_date",
    "run_id",
    "page",
    "manifest_records",
    "raw_records",
    "object_uri",
    "status",
    "checked_at",
)

RECONCILIATION_KEYS: tuple[str, ...] = ("source", "entity", "ingest_date", "run_id", "page")

RAW_PATH_CAPTURE = (
    r"source=([^/]+)/entity=([^/]+)/ingest_date=([^/]+)/run_id=([^/]+)/page=(\d+)\.json"
)
_MANIFEST_PATH_CAPTURE = r"source=([^/]+)/entity=([^/]+)/run_date=([^/]+)/run_id=([^/]+)\.json"

MANIFEST_SCHEMA = (
    "run_id string, source string, entity string, ingest_date string, status string, "
    "records_received int, pages_succeeded int, "
    "pages array<struct<page:int,object_uri:string,object_key:string,sha256:string,"
    "byte_size:int,record_count:int>>"
)


class ManifestValidationError(ValueError):
    """Raised when an ingestion manifest violates its expected contract."""


@dataclass(frozen=True)
class RawPathParts:
    """Identity fields extracted from one raw object path."""

    source: str
    entity: str
    ingest_date: str
    run_id: str
    page: int


def parse_raw_path(path: str) -> RawPathParts | None:
    """Parse a raw S3/Volume path into identity fields."""
    match = re.search(RAW_PATH_CAPTURE, path)
    if match is None:
        return None
    source, entity, ingest_date, run_id, page = match.groups()
    return RawPathParts(source, entity, ingest_date, run_id, int(page))


def parse_manifest_path(path: str) -> tuple[str, str, str, str] | None:
    """Parse a manifest path into source, entity, run_date, run_id."""
    match = re.search(_MANIFEST_PATH_CAPTURE, path)
    if match is None:
        return None
    source, entity, run_date, run_id = match.groups()
    return source, entity, run_date, run_id


def extract_record_count(payload: Mapping[str, Any], entity: str) -> int:
    """Return the number of source records in a raw page payload."""
    if entity == "opportunities":
        for key in ("opportunitiesData", "data", "results"):
            value = payload.get(key)
            if isinstance(value, list):
                return len(value)
        return 0
    if entity in {"transactions", "awards"}:
        value = payload.get("results")
        if isinstance(value, list):
            return len(value)
        return 0
    raise ValueError(f"Unsupported entity for record count: {entity}")


def validate_manifest(manifest: Mapping[str, Any]) -> Mapping[str, Any]:
    """Validate the minimum manifest contract used by reconciliation."""
    run_id = str(manifest.get("run_id") or "").strip()
    if not run_id:
        raise ManifestValidationError("manifest missing run_id")
    pages = manifest.get("pages")
    if not isinstance(pages, list):
        raise ManifestValidationError("manifest.pages must be a list")
    for page in pages:
        if not isinstance(page, Mapping):
            raise ManifestValidationError("manifest.pages entries must be mappings")
        page_no = page.get("page")
        record_count = page.get("record_count")
        if not isinstance(page_no, int):
            raise ManifestValidationError("manifest page number must be int")
        if not isinstance(record_count, int):
            raise ManifestValidationError("manifest record_count must be int")
    return manifest


@dataclass(frozen=True)
class ReconcileRow:
    source: str
    entity: str
    ingest_date: str
    run_id: str
    page: int
    manifest_records: int | None
    raw_records: int | None
    object_uri: str | None
    status: str


def reconcile_counts(
    manifest: Mapping[str, Any], raw_counts_by_page: Mapping[int, int]
) -> list[ReconcileRow]:
    """Compare manifest page counts with parsed raw observation counts."""
    validate_manifest(manifest)
    source = str(manifest.get("source") or "")
    entity = str(manifest.get("entity") or "")
    ingest_date = str(manifest.get("ingest_date") or "")
    run_id = str(manifest.get("run_id") or "")
    rows: list[ReconcileRow] = []
    seen: set[int] = set()
    for page in manifest.get("pages", []):
        page_no = int(page["page"])
        seen.add(page_no)
        manifest_records = int(page["record_count"])
        raw_records = raw_counts_by_page.get(page_no)
        status = "match" if raw_records == manifest_records else "mismatch"
        rows.append(
            ReconcileRow(
                source=source,
                entity=entity,
                ingest_date=ingest_date,
                run_id=run_id,
                page=page_no,
                manifest_records=manifest_records,
                raw_records=raw_records,
                object_uri=str(page.get("object_uri")) if page.get("object_uri") is not None else None,
                status=status,
            )
        )
    for page_no, raw_records in sorted(raw_counts_by_page.items()):
        if page_no in seen:
            continue
        rows.append(
            ReconcileRow(
                source=source,
                entity=entity,
                ingest_date=ingest_date,
                run_id=run_id,
                page=page_no,
                manifest_records=None,
                raw_records=raw_records,
                object_uri=None,
                status="mismatch",
            )
        )
    return rows


def raw_glob(raw_root: str, source: str, entity: str, ingest_date: str | None = None) -> str:
    """Return the raw object glob for one source/entity partition."""
    base = f"{raw_root.rstrip('/')}/source={source}/entity={entity}/"
    if ingest_date:
        return base + f"ingest_date={ingest_date}/*/*.json"
    return base + "*/*/*.json"


def manifest_glob(manifests_root: str) -> str:
    """Return glob covering all manifests under a manifests root."""
    return f"{manifests_root.rstrip('/')}/source=*/entity=*/run_date=*/*.json"


def _quote_table(name: str) -> str:
    return ".".join(f"`{part.strip('`')}`" for part in name.split("."))


def build_merge_sql(target: str, staging_view: str, columns: tuple[str, ...], keys: tuple[str, ...]) -> str:
    """Build a Delta MERGE statement that keeps unrelated history intact."""
    key_set = set(keys)
    if not keys or not set(keys).issubset(columns):
        raise ValueError("MERGE keys must be a non-empty subset of columns")
    join = " AND ".join(f"t.`{key}` <=> s.`{key}`" for key in keys)
    updates = ",\n    ".join(f"t.`{column}` = s.`{column}`" for column in columns if column not in key_set)
    if not updates:
        raise ValueError("MERGE requires at least one non-key column")
    return (
        f"MERGE INTO {_quote_table(target)} AS t\n"
        f"USING {staging_view} AS s\n"
        f"ON {join}\n"
        f"WHEN MATCHED THEN UPDATE SET\n    {updates}\n"
        "WHEN NOT MATCHED THEN INSERT *"
    )


def ensure_schema(spark: SparkSession, catalog: str, schema: str) -> None:
    """Create a Unity Catalog schema when it does not exist."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {_quote_table(f'{catalog}.{schema}')}")


def ensure_delta_table(spark: SparkSession, frame: DataFrame, target: str) -> None:
    """Create an empty Delta table from the staging schema when absent."""
    if spark.catalog.tableExists(target):
        return
    frame.limit(0).write.format("delta").saveAsTable(target)


def merge_frame(spark: SparkSession, frame: DataFrame, target: str, keys: tuple[str, ...]) -> None:
    """Idempotently merge a staging frame into a Delta table."""
    ensure_delta_table(spark, frame, target)
    staging_view = "_staging_bronze_obs"
    frame.createOrReplaceTempView(staging_view)
    try:
        spark.sql(build_merge_sql(target, staging_view, tuple(frame.columns), keys))
    finally:
        spark.catalog.dropTempView(staging_view)


def raw_record_counts(observations: DataFrame) -> DataFrame:
    """Count observation rows per landed raw page."""
    from pyspark.sql import functions as F

    return (
        observations.groupBy("source", "entity", "ingest_date", "run_id", "page")
        .agg(F.count("*").cast("long").alias("raw_records"))
        .select("source", "entity", "ingest_date", "run_id", "page", "raw_records")
    )


def build_reconciliation(raw_counts: DataFrame, manifest_pages: DataFrame) -> DataFrame:
    """Join manifest page counts with observed raw counts and label status."""
    from pyspark.sql import functions as F

    joined = manifest_pages.join(raw_counts, list(RECONCILIATION_KEYS), "full_outer")
    return (
        joined.withColumn(
            "status",
            F.when(F.col("manifest_records") == F.col("raw_records"), F.lit("match")).otherwise(F.lit("mismatch")),
        )
        .withColumn("checked_at", F.current_timestamp())
        .select(*RECONCILIATION_COLUMNS)
    )


@dataclass(frozen=True)
class BronzeOptions:
    """Validated Databricks widget values and derived raw data roots."""

    bucket: str
    catalog: str
    ingest_date: str
    access_mode: str
    volume_root: str

    @property
    def data_root(self) -> str:
        if self.access_mode == "volume":
            return self.volume_root.rstrip("/")
        return f"s3://{self.bucket}"

    @property
    def raw_root(self) -> str:
        return f"{self.data_root}/raw"

    @property
    def manifests_root(self) -> str:
        return f"{self.data_root}/manifests"


def parse_widget_args(
    *,
    bucket: str,
    catalog: str,
    ingest_date: str,
    access_mode: str,
    volume_root: str,
) -> BronzeOptions:
    """Validate raw widget strings and return normalized Bronze options.

    Raises:
        ValueError: If catalog, ingest_date, or access_mode/volume_root values
            are invalid.
    """
    bucket = bucket.strip()
    catalog = catalog.strip()
    ingest_date = ingest_date.strip()
    access_mode = access_mode.strip().lower()
    volume_root = volume_root.strip()
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("catalog must be a simple identifier")
    if ingest_date and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", ingest_date):
        raise ValueError("ingest_date must be YYYY-MM-DD or empty")
    if access_mode not in {"external", "volume"}:
        raise ValueError("access_mode must be external or volume")
    if access_mode == "volume" and not volume_root:
        raise ValueError("access_mode=volume requires volume_root")
    return BronzeOptions(
        bucket=bucket,
        catalog=catalog,
        ingest_date=ingest_date,
        access_mode=access_mode,
        volume_root=volume_root,
    )
