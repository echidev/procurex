from __future__ import annotations

from collections.abc import Mapping
from typing import Any

SENSITIVE_KEYS = ("key", "secret", "token", "authorization", "password")


def redact_mapping(value: Mapping[str, Any]) -> dict[str, Any]:
    """Redact sensitive keys recursively."""
    redacted: dict[str, Any] = {}
    for key, item in dict(value).items():
        lowered = key.lower()
        if any(token in lowered for token in SENSITIVE_KEYS):
            redacted[key] = "<redacted>"
        elif isinstance(item, Mapping):
            redacted[key] = redact_mapping(item)
        elif isinstance(item, list):
            redacted[key] = [redact_mapping(v) if isinstance(v, Mapping) else v for v in item]
        else:
            redacted[key] = item
    return redacted
