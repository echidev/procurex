from __future__ import annotations

from scripts.preflight import runner
from scripts.preflight.models import CheckResult


def test_run_preflight_aggregates(monkeypatch):
    monkeypatch.setattr(runner, "check_sam_env", lambda: CheckResult("env.sam_api_key", "PASS", "ok"))
    monkeypatch.setattr(runner, "check_aws_env", lambda: CheckResult("env.aws_credentials", "WARN", "warn"))
    monkeypatch.setattr(runner, "check_runtime_config", lambda: CheckResult("config.runtime", "PASS", "ok"))
    monkeypatch.setattr(runner, "check_sam_api", lambda: CheckResult("sam.api", "PASS", "ok"))
    monkeypatch.setattr(runner, "check_aws_auth", lambda: CheckResult("aws.auth", "PASS", "ok"))
    monkeypatch.setattr(runner, "check_s3_bucket", lambda write_test=False: CheckResult("s3.bucket", "PASS", "ok"))

    report = runner.run_preflight(target="sam", write_test=False)
    assert report["summary"]["ok"] is True
    assert report["summary"]["counts"]["WARN"] == 1
    assert len(report["results"]) == 6


def test_run_preflight_fail_exit_condition(monkeypatch):
    monkeypatch.setattr(runner, "check_sam_env", lambda: CheckResult("env.sam_api_key", "FAIL", "missing"))
    monkeypatch.setattr(runner, "check_aws_env", lambda: CheckResult("env.aws_credentials", "WARN", "warn"))
    monkeypatch.setattr(runner, "check_runtime_config", lambda: CheckResult("config.runtime", "PASS", "ok"))
    monkeypatch.setattr(runner, "check_sam_api", lambda: CheckResult("sam.api", "SKIP", "skip"))
    monkeypatch.setattr(runner, "check_aws_auth", lambda: CheckResult("aws.auth", "SKIP", "skip"))
    monkeypatch.setattr(runner, "check_s3_bucket", lambda write_test=False: CheckResult("s3.bucket", "SKIP", "skip"))

    report = runner.run_preflight(target="sam", skip_aws=True, skip_sam_api=True)
    assert report["summary"]["ok"] is False


def test_run_preflight_usaspending_target(monkeypatch):
    called = []

    def fake_config():
        called.append("config")
        return CheckResult("config.usaspending", "PASS", "ok")

    def fake_freshness():
        called.append("freshness")
        return CheckResult("usaspending.freshness", "PASS", "ok")

    def fake_api():
        called.append("api")
        return CheckResult("usaspending.transaction_api", "PASS", "ok")

    def fake_award_api():
        called.append("award_api")
        return CheckResult("usaspending.award_api", "PASS", "ok")

    monkeypatch.setattr(runner, "check_usaspending_config", fake_config)
    monkeypatch.setattr(runner, "check_usaspending_freshness", fake_freshness)
    monkeypatch.setattr(runner, "check_usaspending_transaction_api", fake_api)
    monkeypatch.setattr(runner, "check_usaspending_award_api", fake_award_api)

    report = runner.run_preflight(target="usaspending")
    assert report["summary"]["ok"] is True
    assert report["summary"]["target"] == "usaspending"
    assert [item["name"] for item in report["results"]] == [
        "config.usaspending",
        "usaspending.freshness",
        "usaspending.transaction_api",
        "usaspending.award_api",
    ]
    assert called == ["config", "freshness", "api", "award_api"]


def test_run_preflight_rejects_invalid_target():
    try:
        runner.run_preflight(target="invalid")
    except ValueError as exc:
        assert "target must be one of" in str(exc)
    else:
        raise AssertionError("expected ValueError")
