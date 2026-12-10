from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from procurex.storage import s3


def manifest_key(source: str, entity: str, run_date: str, run_id: str) -> str:
    """Return manifest object key."""
    return f"manifests/source={source}/entity={entity}/run_date={run_date}/run_id={run_id}.json"


def idempotency_key(source: str, entity: str, fingerprint: str) -> str:
    """Return idempotency index object key."""
    return f"manifests/source={source}/entity={entity}/idempotency/{fingerprint}.json"


def load_idempotency_index(source: str, entity: str, fingerprint: str) -> dict[str, Any] | None:
    """Load idempotency index when present."""
    key = idempotency_key(source, entity, fingerprint)
    if not s3.object_exists(key):
        return None
    return s3.download_json(key)


def load_manifest_by_key(key: str) -> dict[str, Any]:
    """Load manifest JSON by S3 key."""
    return s3.download_json(key)


def load_manifest(source: str, entity: str, run_date: str, run_id: str) -> dict[str, Any] | None:
    """Load run manifest when present."""
    key = manifest_key(source, entity, run_date, run_id)
    if not s3.object_exists(key):
        return None
    return s3.download_json(key)


def write_manifest(source: str, entity: str, run_date: str, run_id: str, manifest: Mapping[str, Any]) -> dict[str, Any]:
    """Write run manifest and return upload metadata."""
    return s3.upload_json_with_hash(manifest_key(source, entity, run_date, run_id), manifest)


def write_idempotency_index(source: str, entity: str, fingerprint: str, payload: Mapping[str, Any]) -> str:
    """Write idempotency index and return URI."""
    return s3.upload_json(idempotency_key(source, entity, fingerprint), payload)
