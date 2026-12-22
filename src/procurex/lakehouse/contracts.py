"""Lakehouse contracts and pure helpers for PROCUREX medallion layers.

This module centralizes table names, key columns, normalization helpers, and
record extraction used by bronze/silver/gold notebooks. Functions are pure and
unit-testable without Spark.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any

RAW_PAGE_CAPTURE = (
    r"source=([^/]+)/entity=([^/]+)/ingest_date=([^/]+)/run_id=([^/]+)/page=(\d+)\.json"
)

BRONZE_OBSERVATION_KEYS: dict[str, tuple[str, ...]] = {
    "bronze.sam_opportunity_observation": ("source", "run_id", "page", "notice_id", "payload_hash"),
    "bronze.usaspending_award_observation": ("source", "run_id", "page", "award_id", "payload_hash"),
    "bronze.usaspending_transaction_observation": (
        "source",
        "run_id",
        "page",
        "row_fingerprint",
        "payload_hash",
    ),
}

_UEI_RE = re.compile(r"^[A-Z0-9]{12}$")

_LEGAL_SUFFIXES = ("INC", "LLC", "CORP", "CORPORATION", "LTD", "LLP", "LP", "PC", "CO", "COMPANY")

_GENERIC_AWARDS = {"", "0", "00", "000", "0000", "0001", "00000"}


def normalize_display_name(value: Any) -> str | None:
    """Return Title Case display name with normalized punctuation.

    Raw punctuation variants are removed from the canonical form: commas and
    trailing periods before a legal suffix (``"LEIDOS, INC."`` becomes
    ``"Leidos INC"``). Internal periods in acronyms (``W.A.R.N.``) are kept.
    """
    if value is None:
        return None
    text = " ".join(str(value).split())
    if not text:
        return None
    title = text.title()
    title = re.sub(r"\s*,\s*", ", ", title)
    title = re.sub(r",\s+(?=(?:Inc|LLC|Corp|Corporation|Ltd|LLP|Lp|Pc|Co|Company)\.?$)", " ", title, flags=re.IGNORECASE)
    title = re.sub(r"\s*,\s*$", "", title)
    title = re.sub(r"\s+INC\.?$", " INC", title, flags=re.IGNORECASE)
    title = re.sub(r"\s+LLC\.?$", " LLC", title, flags=re.IGNORECASE)
    title = re.sub(r"\s+CORP\.?$", " CORP", title, flags=re.IGNORECASE)
    title = re.sub(r"\s+LTD\.?$", " LTD", title, flags=re.IGNORECASE)
    title = re.sub(r"\s+LLP\.?$", " LLP", title, flags=re.IGNORECASE)
    title = title.strip(",. ")
    return title or None


def split_legal_suffix(value: Any) -> tuple[str | None, str | None]:
    """Return (base normalized name, legal suffix) for display names."""
    normalized = normalize_display_name(value)
    if normalized is None:
        return None, None
    upper = normalized.upper()
    for suffix in _LEGAL_SUFFIXES:
        if upper.endswith(f" {suffix}") or upper == suffix:
            base = normalized[: len(normalized) - len(suffix)].strip(",. ")
            return (base or None), suffix
    return normalized, None



def supplier_key_for(uei: Any, name: Any) -> str:
    """Stable supplier identity key; UEI first, normalized name hash fallback."""
    normalized_uei = normalize_uei(uei)
    if normalized_uei and is_valid_uei(normalized_uei):
        return f"uei:{normalized_uei}"
    base, _ = split_legal_suffix(name)
    key_text = (base or "UNKNOWN").upper()
    return f"name:{sha256_text(key_text)}"


def is_generic_award_id(value: Any) -> bool:
    """Return True for placeholder award ids that do not identify an award."""
    normalized = normalize_identifier(value)
    if normalized is None:
        return True
    return normalized in _GENERIC_AWARDS or len(normalized) <= 4 and normalized.isdigit()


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
    match = re.search(RAW_PAGE_CAPTURE, path)
    if match is None:
        return None
    source, entity, ingest_date, run_id, page = match.groups()
    return RawPathParts(source, entity, ingest_date, run_id, int(page))


def canonical_json(value: Any) -> str:
    """Return deterministic JSON for hashing and row storage."""
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def sha256_text(value: str) -> str:
    """Return SHA-256 hex digest for text."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def payload_hash(value: Any) -> str:
    """Hash a JSON-serializable payload deterministically."""
    return sha256_text(canonical_json(value))


def normalize_identifier(value: Any) -> str | None:
    """Normalize an identifier-like string."""
    if value is None:
        return None
    text = str(value).strip().upper()
    return text or None


def normalize_naics(value: Any) -> str | None:
    """Normalize NAICS as string to preserve leading zeros."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    digits = re.sub(r"\D", "", text)
    if digits:
        return digits.zfill(6) if len(digits) < 6 else digits
    return text


def normalize_uei(value: Any) -> str | None:
    """Normalize UEI; invalid populated values are preserved by callers as-is elsewhere."""
    normalized = normalize_identifier(value)
    return normalized


def is_valid_uei(value: Any) -> bool:
    """Return True when UEI matches the expected 12-char alphanumeric format."""
    normalized = normalize_uei(value)
    return normalized is not None and _UEI_RE.fullmatch(normalized) is not None


def parse_decimal(value: Any) -> str | None:
    """Parse a decimal-like value and return canonical string, preserving sign."""
    if value is None or value == "":
        return None
    try:
        decimal = Decimal(str(value).replace(",", ""))
    except (InvalidOperation, ValueError):
        return None
    normalized = format(decimal.normalize(), "f")
    if "." in normalized:
        normalized = normalized.rstrip("0").rstrip(".")
    return normalized or "0"


def parse_date_iso(value: Any) -> str | None:
    """Parse common source date formats to ISO date string."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    formats = (
        "%Y-%m-%d",
        "%m/%d/%Y",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%SZ",
    )
    for fmt in formats:
        try:
            return datetime.strptime(text, fmt).date().isoformat()
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(text).date().isoformat()
    except ValueError:
        return None


def extract_sam_opportunities(payload: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Extract SAM opportunity records from known payload shapes."""
    for key in ("opportunitiesData", "data", "results"):
        records = payload.get(key)
        if isinstance(records, list):
            return [r for r in records if isinstance(r, dict)]
    return []


def extract_usaspending_rows(payload: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Extract USAspending rows from a search response payload."""
    records = payload.get("results")
    if isinstance(records, list):
        return [r for r in records if isinstance(r, dict)]
    return []


def sam_notice_id(record: Mapping[str, Any]) -> str | None:
    """Return normalized SAM notice identifier."""
    for key in ("noticeId", "noticeid", "notice_id"):
        value = record.get(key)
        if value is not None and str(value).strip():
            return str(value).strip()
    return None


def usaspending_award_id(record: Mapping[str, Any]) -> str | None:
    """Return normalized USAspending award identifier."""
    for key in ("Award ID", "award_id", "generated_unique_award_id", "internal_id"):
        value = record.get(key)
        if value is not None and str(value).strip():
            return str(value).strip()
    return None


def transaction_fingerprint(record: Mapping[str, Any], source: str) -> str:
    """Build deterministic transaction fingerprint from stable business fields."""
    parts = {
        "source": source,
        "generated_internal_id": record.get("generated_internal_id"),
        "internal_id": record.get("internal_id"),
        "award_id": usaspending_award_id(record),
        "mod": record.get("Mod") or record.get("modification_number"),
        "action_date": parse_date_iso(record.get("Action Date") or record.get("action_date")),
        "transaction_amount": parse_decimal(record.get("Transaction Amount") or record.get("transaction_amount")),
        "recipient_uei": normalize_uei(record.get("Recipient UEI") or record.get("recipient_uei")),
        "recipient_name": record.get("Recipient Name") or record.get("recipient_name"),
        "awarding_agency": record.get("Awarding Agency") or record.get("awarding_agency"),
    }
    return sha256_text(canonical_json(parts))


def bronze_observation_rows(
    *,
    source: str,
    entity: str,
    run_id: str,
    ingest_date: str,
    page: int,
    object_uri: str | None,
    input_file: str | None,
    ingested_at: str | None,
    payload: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Convert one raw page payload into bronze observation rows."""
    if source == "sam_gov" and entity == "opportunities":
        records = extract_sam_opportunities(payload)
        rows = []
        for record in records:
            notice_id = sam_notice_id(record)
            rows.append(
                {
                    "source": source,
                    "entity": entity,
                    "run_id": run_id,
                    "ingest_date": ingest_date,
                    "page": page,
                    "object_uri": object_uri,
                    "notice_id": notice_id,
                    "observed_at": ingested_at,
                    "payload_hash": payload_hash(record),
                    "payload_json": canonical_json(record),
                    "input_file": input_file,
                    "ingested_at": ingested_at,
                    "parse_status": "ok" if notice_id else "missing_notice_id",
                }
            )
        return rows

    if source == "usaspending" and entity == "awards":
        rows = []
        for record in extract_usaspending_rows(payload):
            award_id = usaspending_award_id(record)
            rows.append(
                {
                    "source": source,
                    "entity": entity,
                    "run_id": run_id,
                    "ingest_date": ingest_date,
                    "page": page,
                    "object_uri": object_uri,
                    "award_id": award_id,
                    "payload_hash": payload_hash(record),
                    "payload_json": canonical_json(record),
                    "input_file": input_file,
                    "ingested_at": ingested_at,
                    "parse_status": "ok" if award_id else "missing_award_id",
                }
            )
        return rows

    if source == "usaspending" and entity == "transactions":
        rows = []
        for record in extract_usaspending_rows(payload):
            award_id = usaspending_award_id(record)
            fingerprint = transaction_fingerprint(record, source)
            rows.append(
                {
                    "source": source,
                    "entity": entity,
                    "run_id": run_id,
                    "ingest_date": ingest_date,
                    "page": page,
                    "object_uri": object_uri,
                    "award_id": award_id,
                    "generated_internal_id": record.get("generated_internal_id"),
                    "modification_number": record.get("Mod") or record.get("modification_number"),
                    "action_date": parse_date_iso(record.get("Action Date") or record.get("action_date")),
                    "transaction_amount": parse_decimal(
                        record.get("Transaction Amount") or record.get("transaction_amount")
                    ),
                    "row_fingerprint": fingerprint,
                    "payload_hash": payload_hash(record),
                    "payload_json": canonical_json(record),
                    "input_file": input_file,
                    "ingested_at": ingested_at,
                    "parse_status": "ok" if award_id else "missing_award_id",
                }
            )
        return rows

    raise ValueError(f"Unsupported bronze observation source/entity: {source}/{entity}")
