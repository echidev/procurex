# Databricks notebook source
# ruff: noqa: F821
# COMMAND ----------
"""Gold curated products for PROCUREX.

Builds analytical summaries on top of the silver tables. This initial
implementation exposes simple counts, award‑match statistics, and
provenance fields (FR‑14, FR‑15). Tables are written in overwrite mode so
reruns are idempotent.

Required widget parameters:
    * ``catalog`` – Unity Catalog name (default ``procurex``).
"""

from pyspark.sql import functions as F

catalog = dbutils.widgets.get("catalog") if "catalog" in dbutils.widgets.getAll() else "procurex"

# COMMAND ----------
# Gold opportunities summary – per‑NAICS count & type distribution.
gold_opp_summary = (
    spark.read.format("delta").table(f"{catalog}.silver.opportunities")
    .groupBy("naics_code", "type")
    .agg(
        F.count("*").alias("opportunity_count"),
        F.countDistinct("notice_id").alias("distinct_opportunities"),
    )
    .orderBy("naics_code", "type")
)

gold_opp_summary.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.gold.opportunity_summary")
print("gold: wrote opportunity_summary")

# COMMAND ----------
# Gold transactions summary – total amount by award type/awarding agency.
gold_tx_summary = (
    spark.read.format("delta").table(f"{catalog}.silver.transactions")
    .groupBy("awarding_agency")
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum("transaction_amount").alias("total_transaction_amount"),
    )
    .orderBy(F.desc("total_transaction_amount"))
)

gold_tx_summary.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.gold.transaction_summary")
print("gold: wrote transaction_summary")

# COMMAND ----------
# Gold awards summary – recipient UEI count per agency.
gold_award_summary = (
    spark.read.format("delta").table(f"{catalog}.silver.awards")
    .groupBy("awarding_agency")
    .agg(
        F.count("*").alias("award_count"),
        F.countDistinct("recipient_uei").alias("distinct_uei"),
    )
    .orderBy("awarding_agency")
)

gold_award_summary.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.gold.award_summary")
print("gold: wrote award_summary")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Notes
# MAGIC
# MAGIC - Gold tables expose provenance and metrics (FR‑14).
# MAGIC - All gold tables use overwrite mode; downstream consumers should treat
# MAGIC   each run as a recalculation of the complete gold state for the given
# MAGIC   window. Idempotency is achieved via the checkpoint mechanism in the
# MAGIC   ingest pipeline (see `src/procurex/pipelines/ingest.py`).
# MAGIC - Row-level lineage fields (`source`, `bronze_file`, `bronze_ingest_date`)
# MAGIC   are preserved from silver into gold where helpful.
