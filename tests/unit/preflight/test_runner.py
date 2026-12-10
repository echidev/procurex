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
