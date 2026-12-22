# Databricks notebook source
# ruff: noqa: F821
# COMMAND ----------
"""Bronze ingestion: raw JSON pages from S3/Volume to Bronze Delta tables.

Implements TDD Section 6.1 / PRD FR-07:
- raw pages remain immutable in S3 (read only)
- each source record becomes one bronze observation row
- payload preserved as JSON per record + payload_hash
- Delta MERGE for idempotent reruns
- ingestion manifests mirrored to bronze.ingestion_run_manifest
- page-level reconciliation written to ops.bronze_reconciliation
"""

from __future__ import annotations

import re

from pyspark.sql import functions as F

from procurex.lakehouse.bronze import parse_widget_args

# COMMAND ----------
dbutils.widgets.text("bucket", "procurex-mwm-dev", "S3 bucket for raw pages")
dbutils.widgets.text("catalog", "procurex", "Unity Catalog name")
dbutils.widgets.text("ingest_date", "", "Optional date filter YYYY-MM-DD; empty = all")
dbutils.widgets.text("access_mode", "external", "external = s3:// direct; volume = managed volume")
dbutils.widgets.text("volume_root", "", "Volume root when access_mode=volume")

widget_args = parse_widget_args(
    bucket=dbutils.widgets.get("bucket"),
    catalog=dbutils.widgets.get("catalog"),
    ingest_date=dbutils.widgets.get("ingest_date"),
    access_mode=dbutils.widgets.get("access_mode"),
    volume_root=dbutils.widgets.get("volume_root"),
)
bucket = widget_args.bucket
catalog = widget_args.catalog
ingest_date = widget_args.ingest_date
access_mode = widget_args.access_mode
volume_root = widget_args.volume_root
data_root = widget_args.data_root
raw_root = widget_args.raw_root
manifests_root = widget_args.manifests_root


def t(name: str) -> str:
    return f"`{catalog}`.{name}"


spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.bronze")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.ops")
spark.sql(
    f"CREATE TABLE IF NOT EXISTS {t('ops.bronze_reconciliation')} ("
    "source string, entity string, ingest_date string, run_id string, page int, "
    "manifest_records long, raw_records long, object_uri string, status string, checked_at timestamp"
    ") USING DELTA"
)
print(f"bronze: data_root={data_root} raw_root={raw_root} ingest_date={ingest_date or 'ALL'}")

# COMMAND ----------
ENTITY_CONFIG = [
    {
        "source": "sam_gov",
        "entity": "opportunities",
        "target": "bronze.sam_opportunity_observation",
        "array_candidates": ["opportunitiesData", "data", "results"],
        "id_col": "notice_id",
        "id_fields": ["noticeId", "noticeid", "notice_id"],
    },
    {
        "source": "usaspending",
        "entity": "awards",
        "target": "bronze.usaspending_award_observation",
        "array_candidates": ["results"],
        "id_col": "award_id",
        "id_fields": ["Award ID", "award_id", "generated_unique_award_id", "internal_id"],
    },
    {
        "source": "usaspending",
        "entity": "transactions",
        "target": "bronze.usaspending_transaction_observation",
        "array_candidates": ["results"],
        "id_col": "award_id",
        "id_fields": ["Award ID", "award_id", "generated_unique_award_id", "internal_id"],
    },
]


def raw_glob(source: str, entity: str) -> str:
    base = f"{raw_root}/source={source}/entity={entity}/"
    if ingest_date:
        return base + f"ingest_date={ingest_date}/*/*.json"
    return base + "*/*/*.json"


def read_pages(source: str, entity: str):
    path = raw_glob(source, entity)
    try:
        df = spark.read.option("multiLine", True).option("mergeSchema", "true").json(path)
    except Exception as exc:
        if "PATH_NOT_FOUND" in str(exc) or "No such file" in str(exc):
            return spark.createDataFrame([], "_dummy string").limit(0)
        raise
    df = df.withColumn("_input_file", F.col("_metadata.file_path"))
    return df


def pick_array(df, candidates: list[str]):
    expr = F.lit(None)
    for name in candidates:
        if name in df.columns:
            expr = F.when(F.col(name).isNotNull(), F.col(name)).otherwise(expr)
    return expr


def ensure_table(df, target: str):
    if not spark.catalog.tableExists(t(target)):
        df.limit(0).write.format("delta").saveAsTable(t(target))


def merge_df(df, target: str, keys: list[str], columns: list[str]):
    ensure_table(df, target)
    view = "_staging_bronze_obs"
    # dedupe source rows on merge keys to avoid MERGE cardinality violations
    from pyspark.sql.window import Window
    order_candidates = [c for c in ("ingested_at", "started_at", "checked_at") if c in df.columns]
    order_col = F.col(order_candidates[0]).desc_nulls_last() if order_candidates else F.lit(1)
    w = Window.partitionBy(*[F.col(k) for k in keys]).orderBy(order_col)
    df = df.select(*columns).withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
    df.createOrReplaceTempView(view)
    cond = " AND ".join([f"t.`{k}` <=> s.`{k}`" for k in keys])
    updates = ", ".join([f"t.`{c}` = s.`{c}`" for c in columns if c not in keys])
    spark.sql(
        f"MERGE INTO {t(target)} t USING {view} s ON {cond} "
        f"WHEN MATCHED THEN UPDATE SET {updates} WHEN NOT MATCHED THEN INSERT *"
    )
    spark.catalog.dropTempView(view)


# Read manifests first to source observed_at from run started_at.
manifest_glob = f"{manifests_root}/source=*/entity=*/run_date=*/*.json"
observed_at_by_run = None
try:
    _mdf = spark.read.option("multiLine", True).json(manifest_glob)
    _mdf = _mdf.withColumn("_manifest_file", F.col("_metadata.file_path"))
    for colname, pat in [("run_id","run_id=([^/]+)\\.json")]:
        if colname not in _mdf.columns:
            _mdf = _mdf.withColumn(colname, F.regexp_extract(F.col("_manifest_file"), pat, 1))
    if "run_id" in _mdf.columns and "started_at" in _mdf.columns:
        observed_at_by_run = (
            _mdf.select(F.col("run_id"), F.to_timestamp(F.col("started_at")).alias("observed_at_manifest"))
            .where(F.col("run_id").isNotNull() & (F.col("run_id") != ""))
            .groupBy("run_id").agg(F.min("observed_at_manifest").alias("observed_at_manifest"))
        )
except Exception:
    observed_at_by_run = None

raw_count_frames = []

for cfg in ENTITY_CONFIG:
    source = cfg["source"]
    entity = cfg["entity"]
    pages = read_pages(source, entity)
    if len(pages.columns) == 1 and pages.columns[0] == "_dummy":
        print(f"bronze: no pages for {source}/{entity}")
        raw_count_frames.append(spark.createDataFrame([], "source string, entity string, ingest_date string, run_id string, page int, raw_records long"))
        continue

    arr = pick_array(pages, cfg["array_candidates"])
    pages = pages.withColumn("_records", arr)
    pages = pages.withColumn("_record", F.explode_outer("_records"))
    pages = pages.filter(F.col("_record").isNotNull())
    pages = pages.withColumn("payload_json", F.to_json(F.col("_record")))
    pages = pages.withColumn("payload_hash", F.sha2(F.col("payload_json"), 256))
    pages = pages.withColumn("source", F.lit(source))
    pages = pages.withColumn("entity", F.lit(entity))
    pages = pages.withColumn(
        "ingest_date",
        F.regexp_extract(F.col("_input_file"), r"ingest_date=([^/]+)", 1),
    )
    pages = pages.withColumn(
        "run_id",
        F.regexp_extract(F.col("_input_file"), r"run_id=([^/]+)", 1),
    )
    pages = pages.withColumn(
        "page",
        F.regexp_extract(F.col("_input_file"), r"page=(\d+)\.json", 1).cast("int"),
    )
    pages = pages.withColumn("ingested_at", F.current_timestamp())
    pages = pages.withColumn("object_uri", F.col("_input_file"))
    pages = pages.withColumn("observed_at", F.col("ingested_at"))
    if observed_at_by_run is not None:
        pages = pages.join(observed_at_by_run, on="run_id", how="left")
        pages = pages.withColumn("observed_at", F.coalesce(F.col("observed_at_manifest"), F.col("observed_at"))).drop("observed_at_manifest")

    # identifier
    id_expr = F.lit(None).cast("string")
    for f in cfg["id_fields"]:
        id_expr = F.coalesce(id_expr, F.get_json_object(F.col("payload_json"), f"$['{f}']"))
    pages = pages.withColumn(cfg["id_col"], id_expr)

    # keep legacy names expected downstream
    pages = pages.withColumn("input_file", F.col("_input_file"))

    if cfg["target"] == "bronze.sam_opportunity_observation":
        obs = pages.select(
            "source", "entity", "run_id", "ingest_date", "page", "object_uri",
            F.col("notice_id"), F.col("observed_at"), "payload_hash", "payload_json", "input_file",
            F.col("ingested_at").alias("ingested_at"),
        )
        keys = ["source", "run_id", "page", "notice_id", "payload_hash"]
        cols = obs.columns
        merge_df(obs, cfg["target"], keys, cols)
        counts = obs.groupBy("source", "entity", "ingest_date", "run_id", "page").agg(F.count("*").alias("raw_records"))

    elif cfg["target"] == "bronze.usaspending_award_observation":
        obs = pages.select(
            "source", "entity", "run_id", "ingest_date", "page", "object_uri",
            F.col("award_id"), F.col("observed_at"), "payload_hash", "payload_json", "input_file",
            F.col("ingested_at").alias("ingested_at"),
        )
        keys = ["source", "run_id", "page", "award_id", "payload_hash"]
        cols = obs.columns
        merge_df(obs, cfg["target"], keys, cols)
        counts = obs.groupBy("source", "entity", "ingest_date", "run_id", "page").agg(F.count("*").alias("raw_records"))

    else:
        pages = pages.withColumn(
            "generated_internal_id",
            F.get_json_object(F.col("payload_json"), "$.generated_internal_id"),
        )
        pages = pages.withColumn(
            "modification_number",
            F.coalesce(
                F.get_json_object(F.col("payload_json"), "$['Mod']"),
                F.get_json_object(F.col("payload_json"), "$.modification_number"),
            ),
        )
        pages = pages.withColumn(
            "action_date",
            F.get_json_object(F.col("payload_json"), "$['Action Date']"),
        )
        pages = pages.withColumn(
            "transaction_amount",
            F.get_json_object(F.col("payload_json"), "$['Transaction Amount']"),
        )
        pages = pages.withColumn(
            "row_fingerprint",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.coalesce(F.col("source"), F.lit("")),
                    F.coalesce(F.col("generated_internal_id"), F.lit("")),
                    F.coalesce(F.col("award_id"), F.lit("")),
                    F.coalesce(F.col("modification_number"), F.lit("")),
                    F.coalesce(F.col("action_date"), F.lit("")),
                    F.coalesce(F.col("transaction_amount"), F.lit("")),
                    F.coalesce(F.col("payload_hash"), F.lit("")),
                ),
                256,
            ),
        )
        obs = pages.select(
            "source", "entity", "run_id", "ingest_date", "page", "object_uri",
            "award_id", "generated_internal_id", "modification_number", "action_date",
            "transaction_amount", "row_fingerprint", "payload_hash", "payload_json", "input_file",
            F.col("ingested_at").alias("ingested_at"),
        )
        keys = ["source", "run_id", "page", "row_fingerprint", "payload_hash"]
        cols = obs.columns
        merge_df(obs, cfg["target"], keys, cols)
        counts = obs.groupBy("source", "entity", "ingest_date", "run_id", "page").agg(F.count("*").alias("raw_records"))

    raw_count_frames.append(counts)
    print(f"bronze: merged {source}/{entity} -> {cfg['target']}")

# COMMAND ----------
# Mirror manifests
try:
    mdf = spark.read.option("multiLine", True).json(manifest_glob)
    mdf = mdf.withColumn("_manifest_file", F.col("_metadata.file_path"))
    # normalize expected fields from path when missing
    for colname, pat in [("source","source=([^/]+)"),("entity","entity=([^/]+)"),("run_date","run_date=([^/]+)"),("run_id","run_id=([^/]+)\\.json")]:
        if colname not in mdf.columns:
            mdf = mdf.withColumn(colname, F.regexp_extract(F.col("_manifest_file"), pat, 1))
    for needed in ["source","entity","run_id","status","ingest_date"]:
        if needed not in mdf.columns:
            mdf = mdf.withColumn(needed, F.lit(None).cast("string"))
    if ingest_date and "ingest_date" in mdf.columns:
        mdf = mdf.filter((F.col("ingest_date") == ingest_date) | F.col("ingest_date").isNull())
    mdf = mdf.withColumn("manifest_json", F.to_json(F.struct(*[F.col(c) for c in mdf.columns if c != "_manifest_file"])))
    keep = [c for c in ["run_id","source","entity","mode","started_at","finished_at","status","requested_from","requested_to","page_size","pages_requested","pages_succeeded","records_received","records_accepted","records_quarantined","bytes_written","http_status_counts","retry_count","api_latency_ms","source_watermark","raw_object_uris","sha256","code_version","schema_version","ingest_date","manifest_json","_manifest_file"] if c in mdf.columns]
    out = mdf.select(*[F.col(c) for c in keep])
    if "run_id" in out.columns and "source" in out.columns and "entity" in out.columns:
        merge_df(out.filter(F.col("run_id").isNotNull() & (F.col("run_id") != "")), "bronze.ingestion_run_manifest", ["source","entity","run_id"], out.columns)
        print("bronze: mirrored ingestion_run_manifest")
    else:
        print("bronze: manifest mirror skipped: required columns missing")
except Exception as e:
    raise RuntimeError(f"manifest mirror failed: {e}") from e

# COMMAND ----------
# Reconciliation (manifest page counts vs parsed observation counts)
try:
    mdf = spark.read.option("multiLine", True).json(manifest_glob)
    mdf = mdf.withColumn("_manifest_file", F.col("_metadata.file_path"))
    for colname, pat in [("source","source=([^/]+)"),("entity","entity=([^/]+)"),("run_date","run_date=([^/]+)"),("run_id",r"run_id=([^/]+)\.json")]:
        if colname not in mdf.columns:
            mdf = mdf.withColumn(colname, F.regexp_extract(F.col("_manifest_file"), pat, 1))
    for needed in ["source","entity","run_id","status","ingest_date"]:
        if needed not in mdf.columns:
            mdf = mdf.withColumn(needed, F.lit(None).cast("string"))
    if "pages" in mdf.columns and "status" in mdf.columns:
        mp = mdf.select("source","entity","ingest_date","run_id", F.explode_outer("pages").alias("p")).select(
            "source","entity","ingest_date","run_id",
            F.col("p.page").cast("int").alias("page"),
            F.col("p.record_count").cast("long").alias("manifest_records"),
            F.col("p.object_uri").alias("object_uri"),
            F.col("p.sha256").alias("sha256"),
        )
        if ingest_date:
            mp = mp.filter(F.col("ingest_date") == ingest_date)
        rc = raw_count_frames[0]
        for f in raw_count_frames[1:]:
            rc = rc.unionByName(f, allowMissingColumns=True)
        recon = mp.join(rc, ["source","entity","ingest_date","run_id","page"], "full_outer")
        recon = recon.withColumn("status", F.when(F.col("manifest_records") == F.coalesce(F.col("raw_records"), F.lit(0)), F.lit("match")).otherwise(F.lit("mismatch")))
        recon = recon.withColumn("checked_at", F.current_timestamp())
        recon = recon.select("source","entity","ingest_date","run_id","page","manifest_records","raw_records","object_uri","status","checked_at")
        target_exists = spark.catalog.tableExists(t("ops.bronze_reconciliation"))
        if target_exists and ingest_date:
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", ingest_date):
                raise ValueError("ingest_date must be YYYY-MM-DD")
            spark.sql(
                f"DELETE FROM {t('ops.bronze_reconciliation')} WHERE ingest_date = :ingest_date",
                args=[ingest_date],
            )
        elif target_exists and not ingest_date:
            print("bronze: reconciliation full-scope refresh uses merge only (no delete); stale pages remain for review")
        merge_df(recon, "ops.bronze_reconciliation", ["source","entity","ingest_date","run_id","page"], recon.columns)
        print("bronze: reconciliation written")
    else:
        print("bronze: reconciliation skipped: pages/status missing")
except Exception as e:
    raise RuntimeError(f"reconciliation failed: {e}") from e

print("bronze: done")
