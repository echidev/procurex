# Databricks notebook source
# ruff: noqa: F821
# COMMAND ----------
"""Silver transformation scaffold.

Reads bronze Delta tables and produces normalized silver tables. This initial
implementation normalizes identifiers and dates for the known PROCUREX sources
and is idempotent via ``mode("overwrite")`` on the derived silver tables.

Required widget parameters:
    * ``catalog`` – Unity Catalog name (default ``procurex``).

Entity-specific normalization for ``usaspending`` is intentionally expressed
as a typed projection derived from the bronze ``_raw_json`` contract. The
SAM opportunity projection uses the compact schema exercised by the connector
tests (``noticeId``, ``title``, ``postedDate``, ``type``, ``naicsCode``).
"""

from pyspark.sql import functions as F

catalog = dbutils.widgets.get("catalog") if "catalog" in dbutils.widgets.getAll() else "procurex"

# COMMAND ----------
# SAM opportunities ──────────────────────────────────────────────────────────
# Raw wrapper: {totalRecords, limit, offset, opportunitiesData: [...]}
sam_bronze = spark.read.format("delta").table(f"{catalog}.bronze.opportunities")

sam_parsed = (
    sam_bronze.select(
        F.from_json(
            F.col("_raw_json"),
            "struct<totalRecords:int,limit:int,offset:int,opportunitiesData:array<struct<noticeId:string,title:string,postedDate:string,type:string,naicsCode:string>>>",
        ).alias("page"),
        F.col("_source"),
        F.col("_input_file"),
        F.col("_ingest_date"),
    )
    .select(F.explode("page.opportunitiesData").alias("opp"), F.col("_source"), F.col("_input_file"), F.col("_ingest_date"))
    .select(
        F.col("opp.noticeId").alias("notice_id"),
        F.col("opp.title").alias("title"),
        F.to_date(F.col("opp.postedDate")).alias("posted_date"),
        F.col("opp.type").alias("type"),
        F.col("opp.naicsCode").alias("naics_code"),
        F.col("_source").alias("source"),
        F.col("_input_file").alias("bronze_file"),
        F.col("_ingest_date").alias("bronze_ingest_date"),
    )
    .dropDuplicates(["notice_id"])
)

sam_parsed.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.silver.opportunities")
print("silver: wrote opportunities")

# COMMAND ----------
# USAspending transactions ───────────────────────────────────────────────────
# Raw wrapper: {results: [...], page_metadata: {...}}
tx_bronze = spark.read.format("delta").table(f"{catalog}.bronze.transactions")

tx_parsed = (
    tx_bronze.select(
        F.from_json(
            F.col("_raw_json"),
            "struct<results:array<struct<\u0060Award ID\u0060:string,Mod:string,\u0060Action Date\u0060:string,\u0060Transaction Amount\u0060:double,\u0060Recipient Name\u0060:string,\u0060Recipient UEI\u0060:string,\u0060Awarding Agency\u0060:string>>>",
        ).alias("page"),
        F.col("_source"),
        F.col("_input_file"),
        F.col("_ingest_date"),
    )
    .select(F.explode("page.results").alias("row"), F.col("_source"), F.col("_input_file"), F.col("_ingest_date"))
    .select(
        F.col("row.\u0060Award ID\u0060").alias("award_id"),
        F.col("row.Mod").alias("mod"),
        F.to_date(F.col("row.\u0060Action Date\u0060")).alias("action_date"),
        F.col("row.\u0060Transaction Amount\u0060").alias("transaction_amount"),
        F.col("row.\u0060Recipient Name\u0060").alias("recipient_name"),
        F.col("row.\u0060Recipient UEI\u0060").alias("recipient_uei"),
        F.col("row.\u0060Awarding Agency\u0060").alias("awarding_agency"),
        F.col("_source").alias("source"),
        F.col("_input_file").alias("bronze_file"),
        F.col("_ingest_date").alias("bronze_ingest_date"),
    )
    .dropDuplicates(["award_id"])
)

tx_parsed.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.silver.transactions")
print("silver: wrote transactions")

# COMMAND ----------
# USAspending awards — award-specific projection derived from the award endpoint.
# The award endpoint rejects transaction-only fields (Mod, Action Date,
# Transaction Amount), so this projection reads only award-level fields.
award_bronze = spark.read.format("delta").table(f"{catalog}.bronze.awards")

award_parsed = (
    award_bronze.select(
        F.from_json(
            F.col("_raw_json"),
            "struct<results:array<struct<\u0060Award ID\u0060:string,\u0060Recipient Name\u0060:string,\u0060Recipient UEI\u0060:string,\u0060Awarding Agency\u0060:string>>>",
        ).alias("page"),
        F.col("_source"),
        F.col("_input_file"),
        F.col("_ingest_date"),
    )
    .select(F.explode("page.results").alias("row"), F.col("_source"), F.col("_input_file"), F.col("_ingest_date"))
    .select(
        F.col("row.\u0060Award ID\u0060").alias("award_id"),
        F.col("row.\u0060Recipient Name\u0060").alias("recipient_name"),
        F.col("row.\u0060Recipient UEI\u0060").alias("recipient_uei"),
        F.col("row.\u0060Awarding Agency\u0060").alias("awarding_agency"),
        F.col("_source").alias("source"),
        F.col("_input_file").alias("bronze_file"),
        F.col("_ingest_date").alias("bronze_ingest_date"),
    )
    .dropDuplicates(["award_id"])
)

award_parsed.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.silver.awards")
print("silver: wrote awards")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Notes
# MAGIC
# MAGIC - Silver normalizes identifiers, dates, and amounts (PRD FR-08).
# MAGIC - `dropDuplicates` on the business key makes reruns idempotent.
# MAGIC - Field contracts are derived from the connector test fixtures; schema
# MAGIC   drift is handled by not projecting unknown fields at this layer.
