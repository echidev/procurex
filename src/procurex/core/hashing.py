from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Any


def canonical_json_bytes(payload: Mapping[str, Any]) -> bytes:
    """Serialize mapping to deterministic JSON bytes."""
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, default=str).encode("utf-8")


def sha256_bytes(body: bytes) -> str:
    """Return hex SHA-256 digest for bytes."""
    return hashlib.sha256(body).hexdigest()


def stable_hash(payload: Mapping[str, Any]) -> str:
    """Return deterministic hash for mapping payload."""
    return sha256_bytes(canonical_json_bytes(payload))
