"""Integration tests for S3-backed storage using moto's local S3 emulator."""

from __future__ import annotations

import boto3
import pytest
from moto import mock_aws

from procurex.storage import checkpoints, manifests, request_budget, s3

BUCKET = "procurex-test-bucket"
REGION = "us-east-1"


@pytest.fixture
def s3_env(monkeypatch: pytest.MonkeyPatch):
    """Provide an isolated mock S3 bucket and deterministic credentials."""
    monkeypatch.setenv("S3_BUCKET", BUCKET)
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_SECURITY_TOKEN", "testing")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "testing")
    with mock_aws():
        client = boto3.client("s3", region_name=REGION)
        # moto v5 us-east-1 does not need LocationConstraint; for other regions
        # the constraint is added automatically, but create_bucket without it works
        # for us-east-1 and most cases.
        client.create_bucket(Bucket=BUCKET)
        yield BUCKET


def test_upload_download_round_trip_and_sha256(s3_env: str) -> None:
    payload = {"run_id": "r1", "results": [{"a": 1}, {"b": 2}]}
    key = "raw/source=sam_gov/entity=opportunities/ingest_date=2026-01-01/run_id=r1/page=0.json"

    meta = s3.upload_json_with_hash(key, payload)
    assert meta["uri"] == f"s3://{s3_env}/{key}"
    assert meta["sha256"] == s3.sha256_bytes(s3.dumps_json(payload))
    assert s3.object_exists(key) is True

    loaded, etag = s3.download_json_with_etag(key)
    assert loaded == payload
    assert etag
    assert not s3.object_exists("raw/missing.json")
    assert s3.download_json_with_etag("raw/missing.json") == (None, None)


def test_conditional_write_uses_if_none_match_and_if_match(s3_env: str) -> None:
    key = "manifests/budget.json"
    first = {"attempted": 1, "budget": 5}
    second = {"attempted": 2, "budget": 5}

    assert s3.upload_json_if_match(key, first, if_match=None) is True
    assert s3.upload_json_if_match(key, second, if_match=None) is False

    _, etag = s3.download_json_with_etag(key)
    assert etag is not None
    assert s3.upload_json_if_match(key, second, if_match=etag) is True
    assert s3.download_json(key) == second
    assert s3.upload_json_if_match(key, {"attempted": 99}, if_match=etag) is False


def test_request_budget_reservation_and_exhaustion(s3_env: str) -> None:
    date_utc = "2026-01-01"
    kwargs = {"source": "sam_gov", "entity": "opportunities", "date_utc": date_utc, "budget": 2, "run_id": "r1"}

    state = request_budget.reserve_attempt(**kwargs)
    assert state["attempted"] == 1
    assert state["remaining"] == 1

    state, etag = request_budget.load_budget_with_etag("sam_gov", "opportunities", date_utc)
    assert state is not None and state["attempted"] == 1
    assert etag is not None
    assert request_budget.save_budget_conditional(
        "sam_gov", "opportunities", date_utc, {"attempted": 1, "budget": 2}, etag="stale-etag"
    ) is False

    state = request_budget.reserve_attempt(**kwargs)
    assert state["attempted"] == 2
    assert state["remaining"] == 0
    with pytest.raises(request_budget.BudgetExhaustedError):
        request_budget.reserve_attempt(**kwargs)


def test_checkpoint_redaction_manifest_and_idempotency_index(s3_env: str) -> None:
    checkpoints.write_checkpoint("sam_gov", "opportunities", {"watermark": "2026-01-01", "api_key": "SECRET"})
    cp = checkpoints.load_checkpoint("sam_gov", "opportunities")
    assert cp == {"watermark": "2026-01-01", "api_key": "<redacted>"}

    manifest = {"run_id": "r1", "status": "completed", "records_accepted": 3}
    meta = manifests.write_manifest("sam_gov", "opportunities", "2026-01-01", "r1", manifest)
    assert meta["sha256"] == s3.sha256_bytes(s3.dumps_json(manifest))
    assert manifests.load_manifest("sam_gov", "opportunities", "2026-01-01", "r1") == manifest
    assert manifests.load_manifest_by_key(manifests.manifest_key("sam_gov", "opportunities", "2026-01-01", "r1")) == manifest

    fp = "fingerprint123"
    assert manifests.load_idempotency_index("sam_gov", "opportunities", fp) is None
    manifests.write_idempotency_index("sam_gov", "opportunities", fp, {"status": "completed", "run_id": "r1"})
    assert manifests.load_idempotency_index("sam_gov", "opportunities", fp) == {"status": "completed", "run_id": "r1"}
