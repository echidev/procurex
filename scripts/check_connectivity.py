#!/usr/bin/env python3
"""Backward-compatible wrapper for preflight checks.

Runs centralized preflight checks (default target: all for legacy behavior).
"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.preflight.main import main


if __name__ == "__main__":
    # Legacy script name; default to full checks for compatibility.
    if len(sys.argv) == 1:
        sys.argv.extend(["--target", "all"])
    raise SystemExit(main())
