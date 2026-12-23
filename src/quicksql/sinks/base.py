"""Sink: where a cell's result lands, and how downstream cells read it back.

Sinks are the cross-cell interchange: ``write`` materializes the result at the
destination; ``ref_expr`` is the DuckDB-readable expression a downstream cell's
``ref()`` renders to. Instantiated per cell from the merged output config
(``config.make_sink``).
"""

from __future__ import annotations

import hashlib
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any, ClassVar

from ..models import RenderedCell


class Sink(ABC):
    name: ClassVar[str] = ""
    requires: ClassVar[list[str]] = []  # duckdb extensions, e.g. "postgres"
    lands_output: ClassVar[bool] = True  # False for effect-only sinks (none)

    def __init__(self, cfg: dict[str, Any], root: Path) -> None:
        self.cfg = cfg
        self.root = root

    def prepare(self, conn: Any) -> None:
        """Make the destination reachable on the conduit (ATTACH, mkdir, ...)."""

    @abstractmethod
    def write(self, cell: RenderedCell, view: str, conn: Any) -> tuple[int, str]:
        """Land the result view at the destination; return (rows, target)."""

    def stamp(self, cell_name: str) -> str | None:
        """What tells this landed output from any other written to the same
        place, without reading it (a file's mtime and size). A run compares it
        with the one it recorded, so an output that another notebook replaced
        isn't taken for the cell's own. None: nothing there, or can't tell."""
        return None

    @abstractmethod
    def ref_expr(self, cell_name: str) -> str:
        """DuckDB expression for reading this cell's landed output back."""


def path_alias(prefix: str, key: str) -> str:
    """Deterministic ATTACH alias so separately-built sink instances agree."""
    return f"{prefix}_{hashlib.sha1(key.encode()).hexdigest()[:8]}"
