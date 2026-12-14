# Databricks notebook source
# ruff: noqa: F821
# COMMAND ----------
"""Bronze ingestion: raw JSON pages in S3 → bronze Delta tables in UC.

For each source entity, this notebook reads the raw JSON page files produced
by the PROCUREX ingest pipeline under
``s3://<bucket>/raw/source=<source>/entity=<entity>/ingest_date=<date>/run_id=<id>/page=<n>.json``
and appends them into the managed Delta table
``<catalog>.bronze.<entity>``. The payload is preserved verbatim as
``_raw_json``; lineage metadata records the source file and ingest time.
Typed parsing is deferred to the silver layer.

Required widget parameters (Databricks job parameters):
    * ``bucket`` – bucket holding the raw zone (default ``procurex-mwm-dev``).
    * ``catalog`` – Unity Catalog name holding the bronze schema (default ``procurex``).

Optional parameters:
    * ``ingest_date`` – restrict the run to a single ``ingest_date``
      partition; empty means all partitions. Overwrite mode is used so
      reruns are idempotent for the selected scope.
"""

from pyspark.sql import functions as F

# COMMAND ----------
bucket = dbutils.widgets.get("bucket") if "bucket" in dbutils.widgets.getAll() else "procurex-mwm-dev"
catalog = dbutils.widgets.get("catalog") if "catalog" in dbutils.widgets.getAll() else "procurex"
ingest_date = dbutils.widgets.get("ingest_date") if "ingest_date" in dbutils.widgets.getAll() else ""

entities = [
    ("sam_gov", "opportunities"),
    ("usaspending", "transactions"),
    ("usaspending", "awards"),
]

for source, entity in entities:
    raw_glob = f"s3://{bucket}/raw/source={source}/entity={entity}/"
    if ingest_date:
        raw_glob += f"ingest_date={ingest_date}/"
    target = f"{catalog}.bronze.{entity}"

    raw_df = spark.read.text(raw_glob)
    if raw_df.isEmpty():
        print(f"bronze: no raw files found for {source}/{entity} at {raw_glob}")
        continue

    bronze_df = (
        raw_df.select(
            F.input_file_name().alias("_input_file"),
            F.col("value").alias("_raw_json"),
        )
        .withColumn("_source", F.lit(source))
        .withColumn("_entity", F.lit(entity))
        .withColumn("_ingest_date", F.current_date())
        .withColumn("_ingested_at", F.current_timestamp())
    )

    # Overwrite keeps bronze idempotent for the selected ingest_date scope.
    bronze_df.write.format("delta").mode("overwrite").saveAsTable(target)
    print(f"bronze: wrote {bronze_df.count()} row(s) to {target}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Notes
# MAGIC
# MAGIC - Bronze intentionally preserves raw payloads verbatim (FR-07). Parsing,
# MAGIC   typing, and deduplication belong to silver.
# MAGIC - Reruns are idempotent: each run replaces the affected bronze table
# MAGIC   contents for the selected scope via Delta overwrite.
