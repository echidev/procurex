from __future__ import annotations

import json
import os
from collections.abc import Mapping
from typing import Any

from procurex.core.hashing import canonical_json_bytes
from procurex.core.hashing import sha256_bytes as hash_sha256_bytes


class S3ConfigurationError(RuntimeError):
    """Raised when required S3 configuration is missing."""


def _bucket_name() -> str:
    """Return the S3 bucket name from env or config.

    Environment variable ``S3_BUCKET`` takes precedence. If unset, falls back to
    ``config/config.yaml`` ``s3.bucket``.

    Raises:
        S3ConfigurationError: If no bucket is configured.
    """
    bucket = os.environ.get("S3_BUCKET")
    if bucket:
        return bucket
    try:
        from procurex.config.loader import get_config

        bucket = get_config().get_s3_bucket()
    except Exception as exc:
        raise S3ConfigurationError("S3_BUCKET environment variable is required") from exc
    if not bucket:
        raise S3ConfigurationError("S3_BUCKET environment variable is required")
    return str(bucket)


def _region_name() -> str | None:
    region = os.environ.get("AWS_DEFAULT_REGION")
    if region:
        return region
    try:
        from procurex.config.loader import ConfigError, get_config

        return get_config().get_s3_region()
    except ConfigError:
        return None


def _client() -> Any:
    import boto3  # type: ignore[import-untyped]

    region = _region_name()
    if region:
        return boto3.client("s3", region_name=region)
    return boto3.client("s3")


def dumps_json(payload: Mapping[str, Any]) -> bytes:
    """Serialize mapping to deterministic JSON bytes."""
    return canonical_json_bytes(payload)


def sha256_bytes(body: bytes) -> str:
    """Return hex SHA-256 digest for bytes."""
    return hash_sha256_bytes(body)


def upload_json(key: str, payload: Mapping[str, Any]) -> str:
    """Upload a JSON-serialisable payload to an S3 bucket.

    The AWS credentials are resolved by ``boto3``'s default credential chain
    (environment variables, shared credentials file, or IAM role).  No
    credentials are hard-coded or logged.

    Args:
        key: The S3 object key (e.g. ``raw/source=sam_gov/.../page=0.json``).
        payload: A JSON-serialisable mapping.

    Returns:
        An S3 URI in the form ``s3://bucket/key``.

    Raises:
        S3ConfigurationError: If bucket config is missing.
        botocore.exceptions.ClientError: If the upload fails.
    """
    bucket = _bucket_name()
    body = dumps_json(payload)
    client = _client()
    client.put_object(
        Bucket=bucket,
        Key=key,
        Body=body,
        ContentType="application/json",
    )
    return f"s3://{bucket}/{key}"


def upload_json_with_hash(key: str, payload: Mapping[str, Any]) -> dict[str, Any]:
    """Upload JSON payload and return object metadata including SHA-256."""
    bucket = _bucket_name()
    body = dumps_json(payload)
    client = _client()
    client.put_object(
        Bucket=bucket,
        Key=key,
        Body=body,
        ContentType="application/json",
    )
    return {
        "uri": f"s3://{bucket}/{key}",
        "bucket": bucket,
        "key": key,
        "sha256": sha256_bytes(body),
        "byte_size": len(body),
        "content_type": "application/json",
    }


def download_json_with_etag(key: str) -> tuple[dict[str, Any] | None, str | None]:
    """Download JSON object and ETag when present."""
    bucket = _bucket_name()
    client = _client()
    try:
        response = client.get_object(Bucket=bucket, Key=key)
    except Exception as exc:
        response = getattr(exc, "response", None)
        if isinstance(response, dict):
            code = str(response.get("Error", {}).get("Code", ""))
            if code in {"404", "NoSuchKey", "NotFound"}:
                return None, None
        if exc.__class__.__name__ in {"NoSuchKey", "NotFound"}:
            return None, None
        raise
    raw = response["Body"].read()
    payload = json.loads(raw.decode("utf-8"))
    if not isinstance(payload, dict):
        raise S3ConfigurationError(f"S3 object is not a JSON object: s3://{bucket}/{key}")
    etag = response.get("ETag")
    return payload, str(etag) if etag else None


def upload_json_if_match(key: str, payload: Mapping[str, Any], *, if_match: str | None) -> bool:
    """Upload JSON only when ETag matches (or object missing when if_match is None)."""
    bucket = _bucket_name()
    body = dumps_json(payload)
    client = _client()
    kwargs: dict[str, Any] = {
        "Bucket": bucket,
        "Key": key,
        "Body": body,
        "ContentType": "application/json",
    }
    if if_match:
        kwargs["IfMatch"] = if_match
    else:
        kwargs["IfNoneMatch"] = "*"
    try:
        client.put_object(**kwargs)
        return True
    except Exception as exc:
        response = getattr(exc, "response", None)
        if isinstance(response, dict):
            code = str(response.get("Error", {}).get("Code", ""))
            if code in {"PreconditionFailed", "412"}:
                return False
        if exc.__class__.__name__ in {"PreconditionFailed"}:
            return False
        raise


def download_json(key: str) -> dict[str, Any]:
    """Download and parse a JSON object from configured S3 bucket."""
    bucket = _bucket_name()
    client = _client()
    response = client.get_object(Bucket=bucket, Key=key)
    raw = response["Body"].read()
    payload = json.loads(raw.decode("utf-8"))
    if not isinstance(payload, dict):
        raise S3ConfigurationError(f"S3 object is not a JSON object: s3://{bucket}/{key}")
    return payload


def object_exists(key: str) -> bool:
    """Return True when object exists in configured bucket."""
    bucket = _bucket_name()
    client = _client()
    try:
        client.head_object(Bucket=bucket, Key=key)
        return True
    except Exception as exc:
        response = getattr(exc, "response", None)
        if isinstance(response, dict):
            code = str(response.get("Error", {}).get("Code", ""))
            if code in {"404", "NoSuchKey", "NotFound"}:
                return False
        if exc.__class__.__name__ in {"NoSuchKey", "NotFound"}:
            return False
        raise


def upload_bytes(key: str, body: bytes, content_type: str = "application/octet-stream") -> str:
    """Upload raw bytes and return the S3 URI."""
    bucket = _bucket_name()
    client = _client()
    client.put_object(Bucket=bucket, Key=key, Body=body, ContentType=content_type)
    return f"s3://{bucket}/{key}"


def upload_zip(key: str, zip_bytes: bytes) -> dict[str, Any]:
    """Upload a zip file to the configured S3 bucket.

    Args:
        key: S3 object key (e.g. ``bulk/transactions/job123.zip``).
        zip_bytes: Raw bytes of the zip file.

    Returns:
        The upload metadata dict from ``s3.put_object``.
    """
    bucket = _bucket_name()
    client = _client()
    return client.put_object(Bucket=bucket, Key=key, Body=zip_bytes)
