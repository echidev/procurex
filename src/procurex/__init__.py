"""PROCUREX package.

The CLI entry point is imported lazily so lightweight submodules (for example
``procurex.lakehouse.bronze``) can be used on Databricks without pulling in the
connectivity stack.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from procurex.cli.main import main


def __getattr__(name: str) -> Any:
    if name == "main":
        from procurex.cli.main import main

        return main
    raise AttributeError(f"module 'procurex' has no attribute {name!r}")


__all__ = ["main"]
