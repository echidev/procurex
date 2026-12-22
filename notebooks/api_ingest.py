# Databricks notebook source
"""API Incremental Ingest: SAM.gov + USAspending via CLI.

Implements TDD Section 6.1 / Flow: api_ingest -> bronze_ingest -> dbt.

- Memanggil ``procurex ingest`` dengan mode ``incremental`` dan ``--resume``
  agar watermark terambil dari checkpoint (idempotent).
- Urutan pemanggilan mengikuti entity config yang sudah ada.

Catatan:
- CLI membaca ``SAM_API_KEY`` dari environment (Databricks secret scope)
  dan ``S3_BUCKET`` dari config/env. Jangan hardcode kredensial di sini.
- Tiap run ``--resume`` akan otomatis resolve watermark terakhir dari
  checkpoint store; jika belum ada checkpoint, akan error (wajib ada
  run sebelumnya atau manual seed watermark terlebih dahulu).
"""

from __future__ import annotations

from procurex.cli.main import main

INGEST_COMMANDS: list[list[str]] = [
    ["ingest", "sam", "--mode", "incremental", "--resume"],
    ["ingest", "usaspending", "--entity", "transactions", "--mode", "incremental", "--resume"],
    ["ingest", "usaspending", "--entity", "awards", "--mode", "incremental", "--resume"],
]

for argv in INGEST_COMMANDS:
    main(argv)
