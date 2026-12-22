"""Tests for the api_ingest notebook wrapper."""

from __future__ import annotations

import ast
from pathlib import Path


def _ingest_commands() -> list[list[str]]:
    source = Path("notebooks/api_ingest.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    commands: list[list[str]] | None = None
    for node in ast.walk(tree):
        if not isinstance(node, ast.AnnAssign):
            continue
        if isinstance(node.target, ast.Name) and node.target.id == "INGEST_COMMANDS":
            commands = ast.literal_eval(node.value)
    if commands is None:
        raise AssertionError("INGEST_COMMANDS not found in notebooks/api_ingest.py")
    return commands


def test_api_ingest_commands_include_sam_and_usaspending() -> None:
    commands = _ingest_commands()
    assert ["ingest", "sam", "--mode", "incremental", "--resume"] in commands
    assert [
        "ingest",
        "usaspending",
        "--entity",
        "transactions",
        "--mode",
        "incremental",
        "--resume",
    ] in commands
    assert [
        "ingest",
        "usaspending",
        "--entity",
        "awards",
        "--mode",
        "incremental",
        "--resume",
    ] in commands
