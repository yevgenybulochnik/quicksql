"""Executors and their sessions: where a cell's SQL runs.

An ``Executor`` names an engine and opens an ``EngineSession`` per execution
context (engine + connection target). The runner drives the session through the
cell protocol (``runner.execute_cell``): setup statements run for effect, then
the terminal statement is materialized as a temp for same-context consumers
and/or extracted onto the DuckDB conduit, where every sink lands from.

An executor also declares what front-ends need to know about its engine: the
sqlglot ``dialect`` its SQL is written in, and optionally a catalog of the
contexts it reaches, which the TUI browses and the LSP completes from.
"""

from __future__ import annotations

import os
import tempfile
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any, ClassVar

import sqlglot
from sqlglot.tokens import TokenType

from ..errors import ExecutorError
from ..models import CatalogNode, RunContext


def strip_trailing_semicolon(sql: str) -> str:
    return sql.strip().rstrip(";").strip()


def statement_spans(sql: str, dialect: str) -> list[tuple[int, int]]:
    """(start, end) char offsets of each top-level statement in ``sql``.

    Only the tokenizer is used to locate semicolons, so a ``;`` inside a string
    literal or comment is not a split point. Segments holding no real token — a
    run of comments/whitespace, e.g. a collapsed Jinja ``{% if %}`` or a
    trailing-comment tail after the final ``;`` — are dropped. Spans are the raw
    source segments between semicolons (leading/trailing whitespace kept), so
    they tile the source and a cursor offset always lands in one. Returns ``[]``
    on a tokenizer error (e.g. an unterminated literal); the caller decides the
    fallback.
    """
    try:
        tokens = sqlglot.Dialect.get_or_raise(dialect).tokenize(sql)
    except Exception:
        return []
    spans: list[tuple[int, int]] = []
    seg_start, has_token = 0, False
    for tok in tokens:
        if tok.token_type == TokenType.SEMICOLON:
            if has_token:
                spans.append((seg_start, tok.start))
            seg_start, has_token = tok.end + 1, False
        else:
            has_token = True
    if has_token:
        spans.append((seg_start, len(sql)))
    return spans


def split_statements(sql: str, dialect: str) -> list[str]:
    """Split a cell body into individual statements on top-level semicolons.

    Each statement is its *original* text (sqlglot's re-render would rewrite
    dialect-specific syntax, e.g. LIST_TRANSFORM/spacing), so we slice the source
    at the tokenizer's semicolon offsets. On a tokenizer error the whole body is
    treated as one statement so the engine reports the real syntax error, not us.
    """
    stmts = [sql[a:b].strip() for a, b in statement_spans(sql, dialect)]
    return [s for s in stmts if s] or [strip_trailing_semicolon(sql)]


def unwrap_error_context(message: str, prefix: str) -> str:
    """Postgres and DuckDB quote a statement's first line under its error
    (``LINE 1: <sql>``, a caret beneath; DuckDB 2 underlines the whole token
    with several). For a cell's SQL that quicksql
    wrapped (``CREATE TEMP TABLE x AS <sql>``), cut ``prefix`` from that line and
    move the caret with it, so the quote is the cell's own SQL. A line the
    engine already trimmed (``LINE 1: ...``) has lost the prefix; it's kept."""
    lead = "LINE 1: "
    lines = message.split("\n")
    for i, (line, caret) in enumerate(zip(lines, lines[1:])):
        if (
            line.startswith(lead + prefix)
            and set(caret.strip()) == {"^"}
            and caret.index("^") >= len(lead) + len(prefix)
        ):
            lines[i] = lead + line[len(lead) + len(prefix) :]
            lines[i + 1] = caret[len(prefix) :]
            return "\n".join(lines)
    return message


def result_view(cell_name: str) -> str:
    return f"__qsql_{cell_name}"


def register_frame(ctx: RunContext, view: str, frame: Any) -> str:
    """Expose an extracted result on the conduit as `view`.

    Polars frames roundtrip through a temp parquet file (duckdb.register on a
    polars frame needs pyarrow, which only the bigquery extra ships); anything
    else (e.g. a real pyarrow Table) registers directly.
    """
    import polars as pl

    if isinstance(frame, pl.DataFrame):
        if ctx.tmpdir is None:
            ctx.tmpdir = tempfile.mkdtemp(prefix="qsql-run-")
        tmp = Path(ctx.tmpdir) / f"{view}.parquet"
        frame.write_parquet(tmp)
        ctx.conn.execute(
            f'CREATE OR REPLACE TEMP VIEW "{view}" AS SELECT * FROM read_parquet(\'{tmp}\')'
        )
    else:
        ctx.conn.register(view, _normalize_arrow(ctx, frame))
    return view


def _normalize_arrow(ctx: RunContext, frame: Any) -> Any:
    """duckdb cannot scan decimal256 (BigQuery BIGNUMERIC) at any precision:
    downcast to decimal128 when the precision fits DECIMAL(38), else cast to
    string — lossless text, since no duckdb decimal can hold the value."""
    try:
        import pyarrow as pa
    except ImportError:
        return frame
    if not isinstance(frame, pa.Table):
        return frame
    for index, fld in enumerate(frame.schema):
        if not isinstance(fld.type, pa.Decimal256Type):
            continue
        if fld.type.precision <= 38:
            target = pa.decimal128(fld.type.precision, fld.type.scale)
        else:
            target = pa.string()
            ctx.log.append(
                f"column {fld.name!r}: decimal256({fld.type.precision},{fld.type.scale}) "
                f"exceeds duckdb's DECIMAL(38); cast to string"
            )
        frame = frame.set_column(index, fld.name, frame.column(index).cast(target))
    return frame


FIELD_PATH_COLUMNS = ("column", "field_path", "type", "mode", "description")


def field_path_frame(rows: list[tuple[str, str, str, str, str]]) -> Any:
    """A catalog leaf's frame: one row per (column, field_path, type, mode,
    description), mirroring BigQuery's ``information_schema.column_field_paths``
    — one row per path level, intermediate STRUCTs included; a LIST wrapper adds
    no path segment. A flat table's field path is its column name."""
    import polars as pl

    return pl.DataFrame(rows, schema={c: pl.Utf8 for c in FIELD_PATH_COLUMNS}, orient="row")


def info_node(title: str, message: str) -> CatalogNode:
    """A leaf that only says something, e.g. why a context can't be browsed."""
    import polars as pl

    frame = pl.DataFrame({"info": [message]})
    return CatalogNode(title=title, load=lambda: frame)


def database_file_identity(engine: str, path: str | None, root: Path) -> str | None:
    """``Executor.context_identity`` for an engine whose context is a database
    file: its path under ``root``, normalized; None in memory."""
    if not path or path == ":memory:":
        return None
    return f"{engine}:{os.path.abspath(root / path)}"


def engine_input(config: Any, engine: str, shorthand: str = "path") -> dict[str, Any]:
    """The ``input.<engine>`` directive as a dict, ``{}`` when absent. A bare
    string is the engine's shorthand for its main key: ``input: {sqlite: x.db}``
    is ``{path: x.db}``. Read an engine's input through its executor's
    ``input_spec``, which knows the shorthand; the conduit reads duckdb's here."""
    spec = (getattr(config, "input", None) or {}).get(engine)
    if spec is None:
        return {}
    if isinstance(spec, dict):
        return spec
    return {shorthand: spec}


class Executor(ABC):
    name: ClassVar[str] = ""
    # the sqlglot dialect the engine's SQL is written in: cell bodies split into
    # statements in it, and the LSP checks syntax and offers keywords in it.
    # None: no dialect sqlglot knows, so bodies split on generic SQL's tokens
    # and the LSP checks no syntax.
    dialect: ClassVar[str | None] = None
    # engines that keep a per-context session where same-context cells can
    # reference each other as temp tables (in the engine's own dialect)
    supports_context_refs: ClassVar[bool] = False
    # engines that can materialize a multi-statement cell as an in-context temp
    # (run its setup statements, then wrap the terminal statement in CREATE TEMP
    # TABLE AS). False for engines with native scripting that can't be split
    # client-side, so their whole body can't be wrapped (bigquery).
    supports_multistatement_materialization: ClassVar[bool] = True
    # the key a bare string in the cell's input means: {sqlite: x.db} is {path: x.db}
    input_shorthand: ClassVar[str] = "path"

    def input_spec(self, config: Any) -> dict[str, Any]:
        """This engine's ``input.<name>`` directive as a dict, ``{}`` when absent."""
        return engine_input(config, self.name, self.input_shorthand)

    def context_key(self, config: Any) -> str:
        """Cells with equal keys share an execution context (engine + target)."""
        return f"{self.name}:"

    def context_identity(self, config: Any, root: Path) -> str | None:
        """What the context ``config`` names is, whichever notebook names it:
        two notebooks that reach one database agree, two that reach different
        ones differ. The context key by default, which is that already for a
        server; an engine whose key is relative to the notebook (a database
        file's path) resolves it against ``root``. None: nothing outside this
        notebook's own session can reach it (an in-memory database)."""
        return self.context_key(config)

    def split_statements(self, sql: str) -> list[str]:
        """Split the cell body into statements, in the engine's dialect."""
        return split_statements(sql, self.dialect or "")

    @abstractmethod
    def open_session(self, config: Any, ctx: RunContext) -> EngineSession:
        """Connect to the context ``config`` names. The runner keeps the session
        for every cell sharing its ``context_key`` and closes it with the run
        session (or right after the cell, when there is no run session)."""

    # ---- the catalog: optional; an engine without one is listed, not browsed.
    # Nodes load lazily, so building one connects to nothing.

    # whether its catalog's levels are kept on disk across sessions
    # (catalog_store): worth it where a load is a round trip to a server
    catalog_persists: ClassVar[bool] = False

    def catalog(self, config: Any, root: Path) -> CatalogNode | None:
        """The browsable tree of the context ``config`` names (the TUI's
        catalog), or None when it can't be browsed."""
        return None

    def catalog_target(self, target: str, root: Path) -> tuple[str, CatalogNode] | None:
        """A ``@catalog: {<engine>: [target]}`` entry as (row name, tree). The
        row name is the ``context_key`` a cell in that context would have, so
        the two show once. None: the engine takes no @catalog targets."""
        return None

    def catalog_table(self, config: Any, root: Path, parts: list[str]) -> CatalogNode | None:
        """The field-path leaf of a table a cell in the context ``config``
        names reads, for the LSP's column completions. ``parts`` is the table's
        dotted name, qualifiers first; unqualified parts fall back to the
        engine's defaults (a default schema). None when there's no such table."""
        return None

    def redact(self, text: str) -> str:
        """``text`` with this engine's secrets hidden (a DSN's password in an
        error message, say), before the catalog shows it. Free text: hide only
        what is certainly a secret."""
        return text

    def catalog_relations(self, config: Any, root: Path, parts: list[str]) -> list[tuple[str, str]]:
        """(name, detail) candidates for the next segment of a partial dotted
        relation, ``parts`` being the segments typed so far, for the LSP's
        FROM/JOIN completions. [] when the engine offers none."""
        return []


class SessionLost(ExecutorError):
    """The engine rejected a statement because the session it ran in is gone
    (a BigQuery session expires). Nothing ran, so the runner reopens the
    session, re-creates the temps the cell reads, and retries it once."""


class EngineSession(ABC):
    """A live connection to one execution context, opened for the context's
    first cell and shared by the rest: their temp tables live here.

    ``scoped`` says the cell creates or reads this context's temps. A session
    whose scope costs something may run unscoped statements outside it:
    BigQuery runs them as plain jobs, so a cell's script temps don't leak into
    the shared session. Engines without that cost ignore it.
    """

    @abstractmethod
    def execute(self, sql: str, *, scoped: bool = True) -> None:
        """Run one statement for its effect."""

    def fetch(self, sql: str, *, scoped: bool = True) -> Any:
        """Run a query; return its rows as a Polars DataFrame or pyarrow Table."""
        raise NotImplementedError(f"{type(self).__name__} implements neither fetch nor extract")

    def extract(self, sql: str, view: str, ctx: RunContext, *, scoped: bool = True) -> str:
        """Make the rows of ``sql`` readable on the conduit (``ctx.conn``) as
        ``view``; return the name to read them from."""
        return register_frame(ctx, view, self.fetch(sql, scoped=scoped))

    def check(self, sql: str) -> None:
        """Run ``sql`` to the end, keeping no rows, so it raises its own error.
        Asked when landing a result this session extracted lazily failed, to
        tell the query's error from the sink's; an extract that fetched the
        rows already ran the query, so by default there's nothing to do."""

    def materialize(self, name: str, sql: str) -> str:
        """Replace the session temp table ``name`` with the rows of ``sql``;
        return the query that reads it back. Only engines with
        ``supports_context_refs`` are asked."""
        raise NotImplementedError(f"{type(self).__name__} has no temp tables")

    def drop(self, name: str) -> None:
        """Drop the session temp ``name`` if it exists."""

    def alive(self) -> bool:
        """False once the connection is known dead, so the runner reopens it.
        A cheap local check, never a round trip."""
        return True

    def close(self) -> None:
        """Release the connection."""


class DbApiSession(EngineSession):
    """An engine session over a DB-API connection. SQLite and Postgres differ
    only in how they connect, which schema holds temps, and how a cursor names
    a column."""

    engine: ClassVar[str] = ""  # prefixes driver errors: "sqlite: no such table: t"
    # qualifies a DROP so it can only reach a temp: unqualified, the name
    # resolves through the search path to a real table when no temp exists yet
    temp_schema: ClassVar[str] = "temp"

    def __init__(self, con: Any) -> None:
        self.con = con

    def execute(self, sql: str, *, scoped: bool = True) -> None:
        self._run(sql)

    def fetch(self, sql: str, *, scoped: bool = True) -> Any:
        import polars as pl

        cur = self._run(sql)
        if cur.description is None:
            raise ExecutorError(f"{self.engine} query returned no result set")
        cols = [self.column_name(d) for d in cur.description]
        return pl.DataFrame(cur.fetchall(), schema=cols, orient="row")

    def materialize(self, name: str, sql: str) -> str:
        self.drop(name)
        self._run(sql, wrapper=f'CREATE TEMP TABLE "{name}" AS ')
        return f'SELECT * FROM "{name}"'  # temps shadow real tables on reads

    def drop(self, name: str) -> None:
        self._run(f'DROP TABLE IF EXISTS {self.temp_schema}."{name}"')

    def close(self) -> None:
        self.con.close()

    def column_name(self, column: Any) -> str:
        return column[0]

    def _run(self, sql: str, wrapper: str = "") -> Any:
        try:
            return self.con.execute(wrapper + sql)
        except Exception as exc:  # the driver's own errors, whatever their type
            message = unwrap_error_context(str(exc), wrapper) if wrapper else str(exc)
            raise ExecutorError(f"{self.engine}: {message}") from exc
