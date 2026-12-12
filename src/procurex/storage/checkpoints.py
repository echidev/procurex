from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from procurex.core.redaction import redact_mapping
from procurex.storage import s3


def checkpoint_key(source: str, entity: str) -> str:
    """Return canonical S3 checkpoint key for source/entity."""
    return f"checkpoints/source={source}/entity={entity}.json"


def load_checkpoint(source: str, entity: str) -> dict[str, Any] | None:
    """Load checkpoint from S3 if present."""
    key = checkpoint_key(source, entity)
    if not s3.object_exists(key):
        return None
    return s3.download_json(key)


def write_checkpoint(source: str, entity: str, state: Mapping[str, Any]) -> str:
    """Write redacted checkpoint to S3 and return URI."""
    key = checkpoint_key(source, entity)
    return s3.upload_json(key, redact_mapping(state))


def is_checkpoint_compatible(
    checkpoint: Mapping[str, Any],
    *,
    source: str,
    entity: str,
    mode: str,
    window_start: str | None,
    window_end: str | None,
    ncode: str | None,
    fingerprint: str,
) -> tuple[bool, str]:
    """Validate checkpoint compatibility for resume."""
    if str(checkpoint.get("source", source)) != source:
        return False, "source_mismatch"
    if str(checkpoint.get("entity", entity)) != entity:
        return False, "entity_mismatch"
    if str(checkpoint.get("mode", mode)) != mode:
        return False, "mode_mismatch"
    if (
        window_start is not None
        and checkpoint.get("window_start") not in (None, "")
        and str(checkpoint.get("window_start")) != str(window_start)
    ):
        return False, "window_start_mismatch"
    if (
        window_end is not None
        and checkpoint.get("window_end") not in (None, "")
        and str(checkpoint.get("window_end")) != str(window_end)
    ):
        return False, "window_end_mismatch"
    cp_ncode = checkpoint.get("ncode")
    if ncode is not None and cp_ncode not in (None, "") and str(cp_ncode) != str(ncode):
        return False, "ncode_mismatch"
    cp_fp = checkpoint.get("fingerprint")
    if cp_fp and str(cp_fp) != str(fingerprint):
        return False, "fingerprint_mismatch"
    return True, "ok"
