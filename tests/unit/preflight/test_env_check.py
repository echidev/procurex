from __future__ import annotations

from scripts.preflight.checks.env import check_sam_env


def test_sam_env_missing(monkeypatch):
    monkeypatch.delenv("SAM_API_KEY", raising=False)
    r = check_sam_env()
    assert r.status == "FAIL"
    assert "SAM_API_KEY" in r.message


def test_sam_env_present(monkeypatch):
    monkeypatch.setenv("SAM_API_KEY", "dummy")
    r = check_sam_env()
    assert r.status == "PASS"
    assert r.details["present"] is True
