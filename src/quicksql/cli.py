"""The quicksql CLI: init / run / watch / tui / list / show / compile."""

from __future__ import annotations

import json
import sys
import textwrap
import time
from collections import Counter
from pathlib import Path
from typing import Any, Optional

import typer

from .bootstrap import compile_file
from .compiler import Project
from .errors import QsqlError, error_dicts
from .live import protocol as live_protocol
from .live.client import LiveClient, probe
from .live.protocol import LiveError, file_hash
from .overrides import gather_overrides
from .models import RunEvent
from .runner import error_message, run_project
from .scaffold import write_scaffold
from .state import statuses

app = typer.Typer(
    add_completion=False,
    no_args_is_help=False,
    invoke_without_command=True,
    help="quicksql — a notebook for SQL: one file, named cells, comment directives.",
)

FILE_ARG = typer.Argument(Path("base.qsql"), help="The .qsql/.sql notebook file")
SET_OPT = typer.Option(None, "--set", help="Override config: key.path=value (repeatable)")
FRESH_OPT = typer.Option(
    False, "--fresh", help="With --select: run every upstream, also those that are up to date"
)
PLUGINS_OPT = typer.Option(
    None, "--plugins", help="Extra plugin module (dotted name or path/to/file.py, repeatable)"
)

# 2 is click's usage error
EXIT_FAILED = 1  # a cell failed (a skip always has a failed root), or another runtime failure
EXIT_COMPILE = 3  # the notebook is missing or didn't compile, or an unknown cell selected
EXIT_NO_SESSION = 4  # no TUI has the notebook open (or a protocol mismatch, or a timeout)
EXIT_REFUSED = 5  # the live session refused: busy, the file says otherwise, a replaced run


@app.callback()
def main(ctx: typer.Context) -> None:
    if ctx.invoked_subcommand is None:
        _init(Path("base.qsql"))


@app.command()
def init(file: Path = FILE_ARG) -> None:
    """Scaffold a starter notebook (refuses to overwrite)."""
    _init(file)


def _init(file: Path) -> None:
    try:
        write_scaffold(file)
    except FileExistsError:
        typer.secho(f"refusing to overwrite existing {file}", fg="red")
        raise typer.Exit(1)
    typer.echo(f"scaffolded {file} — try: quicksql run {file}")


def _compile(file: Path, sets: list[str] | None, plugins: list[str] | None) -> Project:
    """Compile with the notebook's own registries (the builtins, its
    quicksqlrc.py, --plugins), warnings to stderr; a QsqlError propagates."""
    project = compile_file(file, gather_overrides(list(sets or [])), plugins or ())
    for line, message in project.warnings:
        typer.secho(f"warning: {message}", fg="yellow", err=True)
    return project


def _project(file: Path, sets: list[str] | None, plugins: list[str] | None) -> Project:
    try:
        return _compile(file, sets, plugins)
    except QsqlError as exc:
        typer.secho(str(exc), fg="red")
        raise typer.Exit(EXIT_COMPILE)


def _print_results(results: list) -> bool:
    return _print_cells([r.to_dict() for r in results])


def _print_cells(cells: list[dict[str, Any]]) -> bool:
    """Each result (``RunResult.to_dict``, or a live session's, which adds
    the cell's lines and failing statement) as a line; True if one failed."""
    failed = False
    for r in cells:
        if r["status"] == "ok":
            rows = r["rows"] if r["rows"] is not None else "?"
            typer.secho(
                f"  ok {r['cell']:<24} {rows:>8} rows"
                f"  {r['elapsed'] * 1000:8.1f} ms  -> {r['target']}",
                fg="green",
            )
        elif r["status"] == "skipped":
            typer.secho(f"  skip {r['cell']}: {r['error']}", fg="yellow")
        else:
            failed = True
            first, *rest = (r["error"] or "unknown error").strip().splitlines()
            where = _where(r)
            typer.secho(f"  FAIL {r['cell']}{where}: {first}", fg="red")
            if rest:
                # e.g. duckdb's LINE/caret context; one indent for the whole
                # block keeps the caret under what it points at
                typer.secho(textwrap.indent("\n".join(rest), "      "), fg="red")
    return failed


def _where(r: dict[str, Any]) -> str:
    """`` (lines 4–9, statement 2)``: where a live session's failure is in
    the file. Plain run results carry no lines, and print as they always have."""
    if not r.get("line"):
        return ""
    where = f"lines {r['line']}–{r['line_end']}"
    if r.get("statement"):
        where += f", statement {r['statement']}"
    return f" ({where})"


@app.command()
def run(
    file: Path = FILE_ARG,
    select: Optional[list[str]] = typer.Option(
        None, "--select", "-s", help="Run these cells (+ upstreams that are out of date)"
    ),
    fresh: bool = FRESH_OPT,
    set_: Optional[list[str]] = SET_OPT,
    plugins: Optional[list[str]] = PLUGINS_OPT,
    json_out: bool = typer.Option(
        False, "--json", help="Print one JSON document on stdout instead of progress and a summary"
    ),
    rows: int = typer.Option(
        0, "--rows", min=0,
        help="With --json: add up to N preview rows per ok cell (at most 100, the cached preview)",
    ),
) -> None:
    """Compile and run cells in dependency order, landing each via its sink.

    With --select, an upstream whose output is up to date is read, not rerun. The
    notebook can't tell when a source file or a remote table changed: --fresh reruns
    every upstream to pick that up.

    Exit codes: 0 all ok, 1 a cell failed, 3 the notebook is missing or didn't compile or
    --select names an unknown cell (2 is a usage error)."""
    if rows and not json_out:
        raise typer.BadParameter("only applies with --json", param_hint="'--rows'")
    _refuse_while_live(file, json_out)
    selected = list(select) if select else None
    if json_out:
        _run_json(file, selected, set_, plugins, rows, fresh)
        return
    project = _project(file, set_, plugins)
    try:
        results = run_project(project, select=selected, on_event=_live_event, fresh=fresh)
    except QsqlError as exc:  # an unknown --select cell
        typer.secho(str(exc), fg="red")
        raise typer.Exit(EXIT_COMPILE)
    if _print_results(results):
        raise typer.Exit(EXIT_FAILED)


def _run_json(
    file: Path,
    select: list[str] | None,
    sets: list[str] | None,
    plugins: list[str] | None,
    rows: int,
    fresh: bool,
) -> None:
    """``run --json``: stdout gets the one document and nothing else (no
    progress events), whatever goes wrong; compile warnings stay on stderr."""
    started = time.perf_counter()
    results = []
    errors: list[dict[str, Any]] = []
    status = "ok"
    up_to_date: list[str] = []

    def note(event: RunEvent) -> None:
        up_to_date.extend(event.up_to_date or ())

    try:
        project = _compile(file, sets, plugins)
        results = run_project(project, select=select, on_event=note, fresh=fresh)
    except QsqlError as exc:  # before any cell ran: compile, or an unknown --select
        status, errors = "compile_error", error_dicts(exc)
    except Exception as exc:  # before any cell ran: a plugin that won't import, a locked db
        status, errors = "error", [{"cell": None, "line": None, "message": error_message(exc)}]
    counts = Counter(r.status for r in results)
    if status == "ok" and counts["failed"]:
        status = "failed"
    doc = {
        "file": str(file),
        "status": status,
        "summary": {s: counts[s] for s in ("ok", "failed", "skipped")},
        "elapsed": round(time.perf_counter() - started, 4),
        "errors": errors,
        "cells": [r.to_dict(rows) for r in results],
        "up_to_date": up_to_date,
    }
    # indented for a terminal, one line for a pipe (an agent, jq) — like gh.
    # to_dict is JSON-safe; default=str covers a plugin's odd target (a Path, ...)
    indent = 2 if sys.stdout.isatty() else None
    typer.echo(json.dumps(doc, indent=indent, default=str))
    if status != "ok":
        raise typer.Exit(EXIT_COMPILE if status == "compile_error" else EXIT_FAILED)


def _refuse_while_live(file: Path, json_out: bool = False) -> None:
    """One runner per notebook: while a TUI has it open, runs go through the
    TUI (its keys, or ``quicksql live run``), never a second process racing
    its sinks, its state file and the DuckDB files it holds."""
    if probe(file) is None:
        return
    message = (
        f"a TUI has {file} open: run cells there (r / R) or with `quicksql live run {file}`"
    )
    if json_out:
        doc = {
            "file": str(file), "status": "refused",
            "summary": {"ok": 0, "failed": 0, "skipped": 0}, "elapsed": 0.0,
            "errors": [{"cell": None, "line": None, "message": message}], "cells": [],
            "up_to_date": [],
        }
        typer.echo(json.dumps(doc))
    else:
        typer.secho(message, fg="red")
    raise typer.Exit(EXIT_REFUSED)


def _live_event(event) -> None:
    """Stream run progress; results get their green/red summary from
    _print_results, so only the in-flight kinds print here."""
    if event.kind in ("cell_started", "cell_step"):
        typer.secho(f"  {event.line()}", dim=True)
    elif event.kind == "run_started" and event.up_to_date:
        left_out = ", ".join(event.up_to_date)
        typer.secho(f"  up to date, not run: {left_out} (--fresh runs them too)", dim=True)
    elif event.kind == "note":
        typer.secho(f"  {event.line()}", fg="yellow")


@app.command("list")
def list_cells(
    file: Path = FILE_ARG,
    set_: Optional[list[str]] = SET_OPT,
    plugins: Optional[list[str]] = PLUGINS_OPT,
) -> None:
    """Cells in topo order with engine, sink, autorun, and dependencies."""
    project = _project(file, set_, plugins)
    for name in project.order:
        cell = project.cells[name]
        auto = "on" if cell.config.autorun else "off"
        deps = ", ".join(cell.depends_on) or "-"
        typer.echo(
            f"{name:<26} {cell.engine:>8} -> {cell.sink_type:<8} autorun:{auto}  deps: {deps}"
        )


@app.command()
def show(
    cell: str,
    file: Path = FILE_ARG,
    set_: Optional[list[str]] = SET_OPT,
    plugins: Optional[list[str]] = PLUGINS_OPT,
) -> None:
    """Print one cell's rendered SQL."""
    project = _project(file, set_, plugins)
    if cell not in project.cells:
        typer.secho(f"unknown cell: {cell}", fg="red")
        raise typer.Exit(EXIT_COMPILE)
    typer.echo(project.cells[cell].sql)


@app.command("compile")
def compile_cmd(
    file: Path = FILE_ARG,
    select: Optional[list[str]] = typer.Option(None, "--select", "-s"),
    set_: Optional[list[str]] = SET_OPT,
    plugins: Optional[list[str]] = PLUGINS_OPT,
) -> None:
    """Print rendered SQL for all (or selected) cells."""
    project = _project(file, set_, plugins)
    unknown = [s for s in select or [] if s not in project.cells]
    if unknown:
        typer.secho(f"unknown cell(s) in --select: {', '.join(unknown)}", fg="red")
        raise typer.Exit(EXIT_COMPILE)
    for name in project.order:
        if select and name not in select:
            continue
        typer.echo(f"-- cell: {name}")
        typer.echo(project.cells[name].sql.strip())
        typer.echo("")


@app.command()
def explain(
    file: Path = FILE_ARG,
    set_: Optional[list[str]] = SET_OPT,
    plugins: Optional[list[str]] = PLUGINS_OPT,
) -> None:
    """Show the effective plugin chain and hook participants for this project."""
    project = _project(file, set_, plugins)
    registry = project.registries.plugins

    def names(plugs: list) -> str:
        return " → ".join(f"{p.name}({p.priority})" for p in plugs) or "(none)"

    typer.echo(f"run chain:      {names(registry.chain())} → [execute on engine, land via sink]")
    for hook in (
        "render_context", "after_render", "resolve_engine", "resolve_sink",
        "collect_edges", "sink_config", "should_rerun",
        "after_compile", "before_run", "after_run",
    ):
        typer.echo(f"{hook + ':':<16}{names(registry.overriding(hook))}")
    typer.echo("cells:")
    for name in project.order:
        cell = project.cells[name]
        deps = ", ".join(cell.depends_on) or "-"
        typer.echo(
            f"  {name:<24} {cell.engine} → {cell.sink_type}  ctx: {cell.context}  deps: {deps}"
        )


@app.command()
def watch(
    file: Path = FILE_ARG,
    set_: Optional[list[str]] = SET_OPT,
    plugins: Optional[list[str]] = PLUGINS_OPT,
) -> None:
    """Re-run changed cells (+ downstream dependents) on every save."""
    from .watcher import watch_events

    _refuse_while_live(file)
    project = _project(file, set_, plugins)  # load plugins + fail fast on compile errors
    typer.echo(f"watching {file} — Ctrl+C to stop")
    try:
        for project, event in watch_events(
            file, overrides=gather_overrides(list(set_ or [])), on_event=_live_event,
            project=project, plugins=plugins or (),
        ):
            _watch_cycle(project, event)
    except KeyboardInterrupt:
        pass


def _watch_cycle(project: Project | None, event: Any) -> None:
    """One save's outcome, ending in exactly one final status line: the
    compile error, "nothing to rerun", or the rerun's counts after its results."""
    if project is None:
        typer.secho(f"  compile error: {event}", fg="red")
    elif not event:
        typer.secho("  nothing to rerun", dim=True)
    else:
        _print_results(event)
        counts = Counter(r.status for r in event)
        typer.echo(f"  {counts['ok']} ok, {counts['failed']} failed, {counts['skipped']} skipped")


_STATUS_COLORS = {"ok": "green", "failed": "red", "skipped": "yellow", "stale": "yellow"}


@app.command()
def status(
    file: Path = FILE_ARG,
    json_out: bool = typer.Option(False, "--json", help="Print one JSON document instead"),
    set_: Optional[list[str]] = SET_OPT,
    plugins: Optional[list[str]] = PLUGINS_OPT,
) -> None:
    """Each cell's state: ok, failed or skipped (its last run), stale, or new
    (never run). Stale: its landed output was built from something else than
    the cell would be built from now, because its SQL or result-affecting
    config changed, or an upstream landed a new output since it ran.

    Stale is relative to the notebook: source files and remote tables aren't
    fingerprinted, so a changed CSV or warehouse table leaves a cell ok.

    While a TUI has the notebook open, the status is its live session's: also
    queued and running cells, each cell's autorun, and whether saves rerun."""
    if probe(file) is not None:
        _live_status(file, json_out)
        return
    if json_out:  # like run --json: stdout gets one document, whatever goes wrong
        try:
            doc = {"file": str(file), "live": False, "errors": [], "cells": [
                vars(row) for row in statuses(_compile(file, set_, plugins))
            ]}
        except QsqlError as exc:
            doc = {"file": str(file), "live": False, "errors": error_dicts(exc), "cells": []}
        typer.echo(json.dumps(doc, indent=2 if sys.stdout.isatty() else None))
        if doc["errors"]:
            raise typer.Exit(EXIT_COMPILE)
        return
    rows = statuses(_project(file, set_, plugins))
    for row in rows:
        line = f"  {row.status:<7} {row.cell:<24} {row.reason}".rstrip()
        typer.secho(line, fg=_STATUS_COLORS.get(row.status))


def _live_status(file: Path, json_out: bool) -> None:
    snap = _live_call(file, json_out, lambda c: c.call("snapshot"))
    errors = (snap["compile_error"] or {}).get("errors", [])
    if json_out:
        doc = {
            "file": str(file), "live": True, "errors": errors, "hash": snap["hash"],
            "controls": snap["controls"], "run": snap["run"], "cells": snap["cells"],
        }
        typer.echo(json.dumps(doc, indent=2 if sys.stdout.isatty() else None, default=str))
        if errors:
            raise typer.Exit(EXIT_COMPILE)
        return
    controls, run = snap["controls"], snap["run"]
    head = "live · " + ("armed: saves rerun changed cells" if controls["armed"] else "paused")
    if not controls["autorun_global"]:
        head += " · autorun off for all"
    if run:
        head += f" · run {run['run_id']}: {len(run['done'])}/{len(run['cells'])} done"
    typer.secho(head, bold=True)
    for error in errors:
        typer.secho(f"  compile error (line {error['line']}): {error['message']}", fg="red")
    for cell in snap["cells"]:
        why = cell["reason"] or (cell["error"] or "").strip().partition("\n")[0]
        auto = "" if cell["autorun"]["effective"] else "  [autorun off]"
        line = f"  {cell['status']:<7} {cell['cell']:<24} {why}{auto}".rstrip()
        typer.secho(line, fg=_STATUS_COLORS.get(cell["status"]))


@app.command()
def head(
    cell: str,
    file: Path = FILE_ARG,
    rows: int = typer.Option(10, "--rows", "-n", min=1, max=live_protocol.MAX_ROWS),
    json_out: bool = typer.Option(False, "--json", help="Print one JSON document instead"),
    set_: Optional[list[str]] = SET_OPT,
    plugins: Optional[list[str]] = PLUGINS_OPT,
) -> None:
    """The first rows of a cell's landed output, without running anything.

    Through the open TUI's session when one has the notebook (it reads every
    output, including the DuckDB files the TUI holds), else on a fresh
    connection: Parquet outputs, and databases reachable without an ATTACH.
    Exit 1 when the output can't be read (never landed, or not readable here)."""
    got: dict[str, Any] | None = None
    if probe(file) is not None:
        try:
            with LiveClient.connect(file) as client:
                got = {**client.call("head", cell=cell, rows=rows), "source": "live"}
        except LiveError as err:
            if err.code != live_protocol.NOT_READABLE:
                _live_fail(err, json_out)
    if got is None:
        got = _offline_head(file, cell, rows, set_, plugins, json_out)
    if json_out:
        typer.echo(json.dumps(got, default=str))
        return
    _print_table(got["columns"], got["rows"])


def _offline_head(
    file: Path, cell: str, rows: int, sets: list[str] | None, plugins: list[str] | None,
    json_out: bool,
) -> dict[str, Any]:
    import duckdb

    from .conduit import landed_relation, read_landed

    try:
        project = _compile(file, sets, plugins)
    except QsqlError as exc:  # missing, or doesn't compile: there's no output to name
        _live_fail(LiveError(live_protocol.NO_PROJECT, str(exc)), json_out)
    if cell not in project.cells:
        _live_fail(LiveError(live_protocol.UNKNOWN_CELL, f"unknown cell: {cell}"), json_out)
    relation = landed_relation(project, cell)
    conn = duckdb.connect()
    try:
        got = read_landed(conn, relation, rows)
    finally:
        conn.close()
    if got is None:
        why = "it lands nothing (effect-only)" if relation is None else (
            "it never landed, or it lands in a database only a run attaches "
            "(run it, or open it in the TUI and read it there)"
        )
        _live_fail(LiveError(live_protocol.NOT_READABLE, f"can't read {cell}: {why}"), json_out)
    return {"cell": cell, **got.to_dict(rows), "source": "offline"}


def _print_table(columns: list[str], rows: list[list[Any]], whole: tuple[int, ...] = ()) -> None:
    """Rows as aligned text, each value cut at 40 characters (but the
    ``whole`` columns')."""
    cells = [[_cut(v, i not in whole) for i, v in enumerate(row)] for row in rows]
    widths = [max([len(c)] + [len(r[i]) for r in cells]) for i, c in enumerate(columns)]
    typer.echo("  ".join(c.ljust(w) for c, w in zip(columns, widths)).rstrip())
    for row in cells:
        typer.echo("  ".join(v.ljust(w) for v, w in zip(row, widths)).rstrip())


def _cut(value: Any, cut: bool = True) -> str:
    text = "NULL" if value is None else str(value)
    return text if not cut or len(text) <= 40 else text[:39] + "…"


@app.command()
def skill(
    install: bool = typer.Option(
        False, "--install", help="Copy the skill folder to DIR/.agents/skills/quicksql/"
    ),
    directory: Path = typer.Option(
        Path("."), "--dir", help="With --install: the project, or ~ for every project"
    ),
    force: bool = typer.Option(False, "--force", help="With --install: overwrite edited files"),
    path: bool = typer.Option(False, "--path", help="Print where the packaged skill folder is"),
) -> None:
    """The agent skill for quicksql notebooks (an Agent Skills folder).

    Prints its SKILL.md: the cell format, the offline loop, and working
    alongside an open TUI through `quicksql live`. Its references (directives,
    engines and sinks, the live session, JSON shapes) and runnable examples sit
    next to it: --path says where, --install copies the folder into a project's
    .agents/skills/, which Codex, Gemini CLI and opencode read."""
    from importlib.resources import files

    folder = files("quicksql").joinpath("skill")
    if path:
        typer.echo(str(folder))
        return
    if not install:
        typer.echo(folder.joinpath("SKILL.md").read_text(), nl=False)
        return
    shipped = dict(_skill_files(folder))
    target = directory.expanduser() / ".agents" / "skills" / "quicksql"
    manifest = target / ".installed.json"  # what the last install wrote, by hash
    try:
        installed = json.loads(manifest.read_text())
    except (OSError, ValueError):
        installed = {}
    # edited: changed since it was installed, not merely older than this version
    edited = sorted(
        rel for rel, text in shipped.items()
        if (target / rel).exists()
        and (current := (target / rel).read_text()) != text
        and _digest(current) != installed.get(rel)
    )
    if edited and not force:
        typer.secho(
            f"{target} has edits of its own ({', '.join(edited)}): pass --force to replace them",
            fg="red",
        )
        raise typer.Exit(EXIT_FAILED)
    for rel, text in shipped.items():
        (target / rel).parent.mkdir(parents=True, exist_ok=True)
        (target / rel).write_text(text)
    manifest.write_text(json.dumps({rel: _digest(t) for rel, t in shipped.items()}, indent=1))
    typer.echo(f"installed {target} ({len(shipped)} files)")


def _digest(text: str) -> str:
    import hashlib

    return hashlib.sha256(text.encode()).hexdigest()[:16]


def _skill_files(folder: Any, prefix: str = ""):
    """(relative path, text) of every file in the packaged skill folder."""
    for entry in sorted(folder.iterdir(), key=lambda e: e.name):
        rel = f"{prefix}{entry.name}"
        if entry.is_dir():
            if entry.name != "__pycache__":
                yield from _skill_files(entry, f"{rel}/")
        else:
            yield rel, entry.read_text()


@app.command("directives")
def directives_cmd(
    file: Path = FILE_ARG,
    json_out: bool = typer.Option(False, "--json", help="Print one JSON document instead"),
    markdown: bool = typer.Option(False, "--markdown", help="Print the Markdown reference"),
    plugins: Optional[list[str]] = PLUGINS_OPT,
) -> None:
    """The directives a notebook can write, and the engines and sinks they name.

    Read from the notebook's own registries: the builtins, its quicksqlrc.py
    and --plugins. Each directive's scope (global, cell or both), type,
    default, merge (override, deep, extend), whether editing it reruns the
    cell, and what it does. Without the file, the builtins."""
    from . import vocabulary
    from .bootstrap import registries_for

    try:
        registries = registries_for(file if file.exists() else None, plugins or ())
    except QsqlError as exc:
        typer.secho(str(exc), fg="red")
        raise typer.Exit(EXIT_COMPILE)
    if markdown:
        typer.echo(vocabulary.directives_markdown(registries), nl=False)
        return
    rows = vocabulary.directives(registries)
    if json_out:
        doc = {
            "file": str(file),
            "directives": [d.to_dict() for d in rows],
            "engines": vocabulary.engines(registries),
            "sinks": vocabulary.sinks(registries),
        }
        typer.echo(json.dumps(doc, default=str))
        return
    for d in rows:
        reruns = "editing it reruns the cell" if d.reruns else "editing it reruns nothing"
        origin = "" if d.source == "builtin" else f" · from {d.source}"
        typer.secho(
            f"{d.key}  ({d.scope} · {d.type} · default {vocabulary.yaml_flow(d.default)} · "
            f"{d.merge} · {reruns}{origin})",
            bold=True,
        )
        typer.echo(textwrap.fill(d.description, 88, initial_indent="    ", subsequent_indent="    "))
    typer.echo("")
    typer.echo("engines: " + ", ".join(e["name"] for e in vocabulary.engines(registries)))
    typer.echo("sinks:   " + ", ".join(s["name"] for s in vocabulary.sinks(registries)))


@app.command("usage")
def usage_cmd(
    notebooks: Optional[list[Path]] = typer.Argument(
        None, help="Report on these notebooks' contexts (none: every context, by its hash)"
    ),
    sets: Optional[list[str]] = SET_OPT,
    plugins: Optional[list[str]] = PLUGINS_OPT,
    days: int = typer.Option(90, "--days", min=1, help="Read the last N days of the log"),
    top: int = typer.Option(20, "--top", min=1, help="Show the N highest-scoring tables"),
    columns: int = typer.Option(15, "--columns", min=0, help="Show N columns per table"),
    engine: Optional[str] = typer.Option(
        None, "--engine", help="Only tables on this engine (file: the files)"
    ),
    tables: Optional[list[str]] = typer.Option(
        None,
        "--table",
        help="Only tables this names: a glob on the name or its end, any case "
        "(claims, public.*, postgres:public.claims; repeatable)",
    ),
    half_life: float = typer.Option(
        30.0, "--half-life", help="Days for a use to count half as much"
    ),
    load: bool = typer.Option(
        False,
        "--load",
        help="Load the columns of tables the catalog doesn't have on disk (DuckDB, SQLite, files)",
    ),
    json_out: bool = typer.Option(False, "--json", help="Print one JSON document instead"),
    markdown: bool = typer.Option(False, "--markdown", help="Print Markdown, an agent's format"),
) -> None:
    """The source tables notebooks read, and the columns they read from them.

    Ranked from the usage log, which records nothing unless QSQL_USAGE=1 is
    set where notebooks run (run, watch, tui). A use is a (notebook, day);
    score weighs recent uses. --table looks one table up, however far down
    the ranking it is.

    With NOTEBOOKS, each compiles as `run` would (--set, --plugins) and the
    report shows what every logged notebook read on their contexts, named by
    their cells, with types and descriptions from the catalog on disk
    (BigQuery, Postgres; --load reaches the engines for the rest). Only the
    notebooks named compile. It reads only files, so it
    works while a TUI has a notebook open."""
    from . import usage

    if half_life <= 0:
        raise typer.BadParameter("must be more than 0", param_hint="--half-life")
    if json_out and markdown:
        raise typer.BadParameter("choose one of --json and --markdown")
    if load and not notebooks:
        raise typer.BadParameter("needs a NOTEBOOK: its catalogs are what loads", param_hint="--load")
    projects = [_project(notebook, sets, plugins) for notebook in notebooks or []]
    try:
        found = usage.report(
            projects, days=days, half_life=half_life, engine=engine, asked=tables or (), load=load
        )
    except QsqlError as exc:  # a curation file that doesn't read
        typer.secho(str(exc), fg="red")
        raise typer.Exit(EXIT_FAILED)
    if json_out:
        typer.echo(json.dumps(usage.to_json(found, top, columns)))
    elif markdown:
        typer.echo(usage.to_markdown(found, top, columns), nl=False)
    else:
        typer.echo(usage.to_text(found, top, columns), nl=False)


# ---------- quicksql live: an agent alongside the open TUI ----------

live_app = typer.Typer(
    no_args_is_help=True,
    help="Talk to the TUI that has a notebook open: watch its runs, wait for a save's "
    "outcome, read outputs, and drive it as its keys do. Exit codes: 0 ok, 1 a cell or "
    "query failed, 2 usage, 3 compile error or unknown cell, 4 no TUI has the notebook "
    "(or a timeout), 5 refused (busy, or the file says otherwise).",
)
app.add_typer(live_app, name="live")

_EXIT_FOR = {
    live_protocol.NO_SESSION: EXIT_NO_SESSION,
    live_protocol.PROTOCOL_MISMATCH: EXIT_NO_SESSION,
    live_protocol.TIMEOUT: EXIT_NO_SESSION,
    live_protocol.EVENTS_LOST: EXIT_NO_SESSION,
    live_protocol.BUSY: EXIT_REFUSED,
    live_protocol.REFUSED: EXIT_REFUSED,
    live_protocol.UNKNOWN_CELL: EXIT_COMPILE,
    live_protocol.NO_PROJECT: EXIT_COMPILE,
    live_protocol.INVALID: 2,
    live_protocol.UNKNOWN_METHOD: 2,
    live_protocol.UNSUPPORTED: 2,
    live_protocol.NOT_READABLE: EXIT_FAILED,
    live_protocol.QUERY_FAILED: EXIT_FAILED,
    live_protocol.UNKNOWN_PATH: EXIT_COMPILE,
    live_protocol.LOAD_FAILED: EXIT_FAILED,
    live_protocol.INTERNAL: EXIT_FAILED,
}

JSON_OPT = typer.Option(False, "--json", help="Print one JSON document on stdout instead")


def _live_fail(err: LiveError, json_out: bool) -> None:
    if json_out:
        typer.echo(json.dumps({"error": err.to_dict()}))
    else:
        typer.secho(f"{err.code}: {err.message}", fg="red", err=True)
    raise typer.Exit(_EXIT_FOR.get(err.code, EXIT_FAILED))


def _live_call(file: Path, json_out: bool, fn: Any) -> Any:
    """``fn(client)`` against the notebook's live session; a LiveError
    becomes its message (or JSON) and exit code."""
    try:
        with LiveClient.connect(file) as client:
            return fn(client)
    except LiveError as err:
        _live_fail(err, json_out)


def _say(doc: Any, json_out: bool, text: str) -> None:
    typer.echo(json.dumps(doc, default=str) if json_out else text)


def _controls_text(controls: dict[str, Any]) -> str:
    text = "armed: saves rerun changed cells" if controls["armed"] else "paused: saves don't rerun"
    if not controls["autorun_global"]:
        text += "; autorun off for all"
    if controls["autorun_off"]:
        text += f"; autorun off: {', '.join(controls['autorun_off'])}"
    return text


@live_app.command("arm")
def live_arm(file: Path = FILE_ARG, json_out: bool = JSON_OPT) -> None:
    """Arm watch reruns, as p does: a save reruns the cells it changed."""
    controls = _live_call(file, json_out, lambda c: c.call("arm"))
    _say(controls, json_out, _controls_text(controls))


@live_app.command("disarm")
def live_disarm(file: Path = FILE_ARG, json_out: bool = JSON_OPT) -> None:
    """Pause watch reruns: a save only recompiles."""
    controls = _live_call(file, json_out, lambda c: c.call("disarm"))
    _say(controls, json_out, _controls_text(controls))


@live_app.command("autorun")
def live_autorun(
    state: str = typer.Argument(..., help="on or off"),
    file: Path = FILE_ARG,
    select: Optional[list[str]] = typer.Option(None, "--select", "-s", help="These cells"),
    all_: bool = typer.Option(False, "--all", help="Every cell (the A key)"),
    json_out: bool = JSON_OPT,
) -> None:
    """Switch the session's autorun for cells (the a key) or for all (A).

    Only the file switches a cell on for good: `on` for a cell whose file says
    `autorun: false` is refused (exit 5) with the line to edit."""
    if state not in ("on", "off"):
        raise typer.BadParameter("on or off", param_hint="'STATE'")
    if not all_ and not select:
        raise typer.BadParameter("name cells with -s, or pass --all", param_hint="'--select'")
    params = {"on": state == "on", **({"all": True} if all_ else {"cells": list(select)})}
    controls = _live_call(file, json_out, lambda c: c.call("autorun", **params))
    _say(controls, json_out, _controls_text(controls))


@live_app.command("run")
def live_run(
    file: Path = FILE_ARG,
    select: Optional[list[str]] = typer.Option(
        None, "--select", "-s", help="Run these (+ upstreams that are out of date)"
    ),
    fresh: bool = FRESH_OPT,
    all_: bool = typer.Option(False, "--all", help="Run every cell, and arm (the R key)"),
    cancel: bool = typer.Option(False, "--cancel", help="Replace a run under way instead of refusing"),
    wait: bool = typer.Option(False, "--wait", help="Wait for the run and print its results"),
    timeout: float = typer.Option(600, "--timeout", help="With --wait: seconds to wait"),
    json_out: bool = JSON_OPT,
) -> None:
    """Run cells in the TUI, as r and R do (with --fresh, as ctrl+r does).

    Refused (exit 5) while a run is under way, unless --cancel. With --wait, the same document as
    `quicksql run --json`, and exit 1 if a cell failed."""
    if not all_ and not select:
        raise typer.BadParameter("name cells with -s, or pass --all", param_hint="'--select'")
    started = time.perf_counter()

    def go(client: LiveClient) -> Any:
        params = {"all": True} if all_ else {"cells": list(select)}
        run_id = client.call("run", cancel=cancel, fresh=fresh, **params)["run_id"]
        if not wait:
            return {"run_id": run_id}
        return client.call("run.wait", run_id=run_id, timeout=timeout)

    got = _live_call(file, json_out, go)
    if not wait:
        _say(got, json_out, f"run {got['run_id']} started in the TUI")
        return
    counts = got["summary"]
    status = got["state"] if got["state"] != "finished" else ("failed" if counts["failed"] else "ok")
    if json_out:
        doc = {
            "file": str(file), "run_id": got["run_id"], "status": status, "summary": counts,
            "elapsed": round(time.perf_counter() - started, 4), "errors": [],
            "cells": got["cells"], "up_to_date": got.get("up_to_date", []),
        }
        typer.echo(json.dumps(doc, default=str))
    else:
        _print_cells(got["cells"])
        typer.echo(f"  run {got['run_id']}: {status}")
    if status in ("replaced", "dropped"):
        raise typer.Exit(EXIT_REFUSED)
    if status == "failed":
        raise typer.Exit(EXIT_FAILED)


@live_app.command("cancel")
def live_cancel(file: Path = FILE_ARG, json_out: bool = JSON_OPT) -> None:
    """Stop the run under way after its current cell."""
    got = _live_call(file, json_out, lambda c: c.call("cancel"))
    if not got["cancelled"]:
        text = "no run under way"
    else:
        text = "cancelled" + (f"; won't run: {', '.join(got['not_run'])}" if got["not_run"] else "")
    _say(got, json_out, text)


@live_app.command("wait")
def live_wait(
    file: Path = FILE_ARG,
    timeout: float = typer.Option(600, "--timeout", help="Seconds to wait"),
    json_out: bool = JSON_OPT,
) -> None:
    """Wait for the outcome of the file as saved now (run it after a save).

    Returns once the TUI has finished reacting to the file as it is now
    (compiled it, and rerun what changed if armed), and prints the outcome:
    ran, paused, nothing_to_rerun or compile_failed. Exit 1 if a cell
    failed, 3 on a compile error."""
    try:
        h = file_hash(file)
    except OSError as exc:
        raise typer.BadParameter(str(exc), param_hint="'FILE'")
    got = _live_call(file, json_out, lambda c: c.call("wait", hash=h, timeout=timeout))
    if json_out:
        typer.echo(json.dumps(got, default=str))
    else:
        _print_outcome(got)
    if got["state"] == "compile_failed":
        raise typer.Exit(EXIT_COMPILE)
    if got["summary"]["failed"]:
        raise typer.Exit(EXIT_FAILED)


def _print_outcome(got: dict[str, Any]) -> None:
    state = got["state"]
    later = " (a later save superseded yours)" if got.get("superseded") else ""
    if state == "paused":
        changed = ", ".join(got["changed"]) or "nothing"
        typer.echo(f"paused{later}: changed {changed}; saves don't rerun "
                   "(`quicksql live arm`, or press p in the TUI)")
    elif state == "nothing_to_rerun":
        typer.echo(f"nothing to rerun{later}")
    elif state == "compile_failed":
        typer.secho(f"compile error{later}:", fg="red")
        for error in got["errors"]:
            where = f"line {error['line']}" if error.get("line") else "notebook"
            typer.secho(f"  {where}: {error['message']}", fg="red")
    else:
        counts = got["summary"]
        typer.echo(f"ran{later}: {counts['ok']} ok, {counts['failed']} failed, "
                   f"{counts['skipped']} skipped")
        _print_cells(got["results"])


@live_app.command("events")
def live_events(
    file: Path = FILE_ARG,
    follow: bool = typer.Option(False, "--follow", "-f", help="Keep streaming new events"),
    since: Optional[int] = typer.Option(None, "--since", help="Only events after this seq"),
    kinds: Optional[str] = typer.Option(None, "--kinds", help="Comma-separated kinds to keep"),
) -> None:
    """The session's events as NDJSON, one per line.

    Kinds: compiled,
    compile_failed, run_started, cell_started, cell_finished, run_finished,
    run_ended, settled, controls_changed, catalog_invalidated, notebook_closed.
    Without --follow, the recent ones (after --since) and exit."""
    wanted = [k for k in (kinds or "").split(",") if k]

    def show(event: dict[str, Any]) -> None:
        if not wanted or event["kind"] in wanted:
            typer.echo(json.dumps(event, default=str))
            sys.stdout.flush()

    def go(client: LiveClient) -> None:
        if not follow:
            params = {} if since is None else {"seq": since}
            for event in client.call("events.since", **params)["events"]:
                show(event)
            return
        for event in client.events(since=since, kinds=wanted or None):
            show(event)

    try:
        _live_call(file, True, go)
    except KeyboardInterrupt:
        pass


@live_app.command("query")
def live_query(
    sql: str,
    file: Path = FILE_ARG,
    rows: int = typer.Option(20, "--rows", "-n", min=1, max=live_protocol.MAX_ROWS),
    json_out: bool = JSON_OPT,
) -> None:
    """One read-only SELECT through the TUI's session.

    Each landed cell is a view named after it: `SELECT status, count(*) FROM orders GROUP BY 1`.
    Anything but one SELECT (FROM, SUMMARIZE, DESCRIBE) is refused (exit 5)."""
    got = _live_call(file, json_out, lambda c: c.call("query", sql=sql, rows=rows))
    if json_out:
        typer.echo(json.dumps(got, default=str))
    else:
        _print_table(got["columns"], got["rows"])


def _freshness(got: dict[str, Any]) -> str:
    """How a catalog page says where its level came from: `` · cached 2 h
    ago, refreshing`` (a TUI that predates ages says only cached)."""
    if not got.get("cached"):
        return ""
    age = got.get("age") or 0
    for unit, seconds in (("d", 86400), ("h", 3600), ("min", 60)):
        if age >= seconds:
            note = f" · cached {age // seconds} {unit} ago"
            break
    else:
        note = " · cached"
    return note + (", refreshing" if got.get("stale") else "")


@live_app.command("catalog")
def live_catalog(
    file: Path = FILE_ARG,
    path: Optional[list[str]] = typer.Argument(
        None, help="The level to read: a row name per level, from the top"
    ),
    rows: int = typer.Option(200, "--rows", "-n", min=1, max=live_protocol.MAX_ROWS),
    offset: int = typer.Option(0, "--offset", min=0, help="The first row to show"),
    match: Optional[str] = typer.Option(
        None, "--match", help="Only rows whose name (at a table: field path) contains this, any case"
    ),
    columns: Optional[str] = typer.Option(None, "--columns", help="Comma-separated columns to show"),
    top_level: bool = typer.Option(
        False, "--top-level", help="At a table: top-level columns only, no nested field paths"
    ),
    refresh: bool = typer.Option(False, "--refresh", help="Load the level afresh, not from the cache"),
    timeout: float = typer.Option(60, "--timeout", help="Seconds to wait for a load (it carries on)"),
    json_out: bool = JSON_OPT,
) -> None:
    """Read the schema catalog the TUI's Catalog tab shows, a level at a time.

    The top level lists the notebook's contexts (engine connections), its @catalog
    targets and its cells' outputs; name one to go a level down, then a schema or
    dataset, then a table, whose rows are its columns' field paths and types. Each
    row's name is the next path segment: `quicksql live catalog NOTEBOOK
    bigquery:proj sales orders`. Metadata only, never table contents. Exit 3 for a
    path that leads nowhere (the error names the closest rows), 1 when a load fails."""
    params: dict[str, Any] = {
        "path": list(path or []), "offset": offset, "rows": rows, "top_level": top_level,
        "refresh": refresh, "timeout": timeout,
    }
    if match:
        params["match"] = match
    if columns:
        params["columns"] = [c.strip() for c in columns.split(",") if c.strip()]

    def go(client: LiveClient) -> Any:
        if "catalog" not in client.hello.get("methods", ()):
            raise LiveError(
                live_protocol.UNKNOWN_METHOD,
                "this TUI predates `quicksql live catalog`: restart it to read the catalog",
            )
        return client.call("catalog", **params)

    got = _live_call(file, json_out, go)
    if json_out:
        typer.echo(json.dumps(got, default=str))
        return
    shown = len(got["rows"])
    span = f"{got['offset'] + 1}–{got['offset'] + shown} of {got['total']}" if shown else f"0 of {got['total']}"
    typer.secho(f"{got['title']} · {span}{_freshness(got)}", bold=True)
    table_columns, table_rows, whole = got["columns"], got["rows"], ()
    names = got["names"]
    if names is not None:  # what to type to go deeper: shown whole, once
        held = [i for i in range(len(table_columns)) if [r[i] for r in table_rows] == names]
        if held:
            whole = (held[0],)
        else:
            table_columns = ["name", *table_columns]
            table_rows = [[name, *row] for name, row in zip(names, table_rows)]
            whole = (0,)
    _print_table(table_columns, table_rows, whole)
    if got["next_offset"] is not None:
        typer.echo(f"more: --offset {got['next_offset']}")


@live_app.command("focus")
def live_focus(
    cell: str,
    file: Path = FILE_ARG,
    tab: Optional[str] = typer.Option(None, "--tab", help="sql, data, config, log or catalog"),
    json_out: bool = JSON_OPT,
) -> None:
    """Select a cell in the TUI (and show a tab) to point the person at it."""
    if tab is not None and tab not in ("sql", "data", "config", "log", "catalog"):
        raise typer.BadParameter("sql, data, config, log or catalog", param_hint="'--tab'")
    _live_call(file, json_out, lambda c: c.call("focus", cell=cell, tab=tab))
    _say({}, json_out, f"focused {cell}")


@live_app.command("notify")
def live_notify(
    message: str,
    file: Path = FILE_ARG,
    severity: str = typer.Option("information", "--severity", help="information, warning or error"),
    json_out: bool = JSON_OPT,
) -> None:
    """Show the person a toast in the TUI (and log it)."""
    _live_call(file, json_out, lambda c: c.call("notify", message=message, severity=severity))
    _say({}, json_out, "notified")


@app.command()
def tui(
    file: Path = FILE_ARG,
    set_: Optional[list[str]] = SET_OPT,
    plugins: Optional[list[str]] = PLUGINS_OPT,
) -> None:
    """Open the interactive TUI (VisiData-style keys, reflect-only)."""
    try:
        from .tui import QsqlApp
    except ModuleNotFoundError as exc:
        if (exc.name or "").partition(".")[0] != "textual":
            raise  # a bug of ours, not the missing extra
        typer.secho("the TUI needs the 'tui' extra: pip install 'quicksql[tui]'", fg="red")
        raise typer.Exit(1)
    if file.exists():
        _project(file, set_, plugins)  # fail fast on compile errors
    QsqlApp(
        path=file, overrides=gather_overrides(list(set_ or [])), plugins=plugins or (),
        live=True,
    ).run()


@app.command()
def lsp() -> None:
    """Run the quicksql language server over stdio (linting + column completion).

    Point your editor's LSP client at ``quicksql lsp`` for a ``.qsql`` file — see
    editors/nvim/qsql.lua for a Neovim setup."""
    try:
        from .lsp.server import start_io
    except ImportError:
        typer.secho(
            "the language server needs the 'lsp' extra: pip install 'quicksql[lsp]'",
            fg="red",
        )
        raise typer.Exit(1)
    start_io()
