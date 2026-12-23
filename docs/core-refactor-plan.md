# Plan: in-place refactor toward a minimal core

**Status:** in progress. Proposed 2026-10-15; revised 2026-10-30 after a review of the
plan (phase dependencies, Phase 3/4/7/8 design corrections, Phase 5 made optional).

**Progress (2026-10-31):**
- Done — within a run, downstream of a failed cell is skipped, not run on stale data;
  `RunResult.status` is `ok` | `failed` | `skipped`, shown as `⊘` in the TUI and `skip` in
  the CLI (`b80d936`, `08eb63b`, `7185bba`). The core of Phase 2.
- Done — `@dev_limit` removed rather than fixed; write `LIMIT` in the cell's SQL
  (`75bffb9`).
- Done — readable failures: `RunResult.error` is the engine's message, `traceback` rides
  apart, `ok` is a plain property of `status`; the CLI prints the message with DuckDB's
  context indented beneath (`439517a..ed58981`).
- Done — the cross-run skip: exact reruns rerun an upstream that wasn't ok this session
  (`224f100..155246d`).
- Done — `run --json [--rows N]` and exit codes 1 = a cell failed, 3 = compile error or
  invalid selection, for every command (`53fcfc5..d1575d9`). Phase 2 is complete.
- Done — the TUI gives each opened notebook its own `RunSession`, so a rerun after `o`
  can't read the previous notebook's temps, and logs a failed cell's full message once
  instead of on every cursor move (`d65a35b..247fcd5`). Two Phase 9 issues, fixed early.
- Done — dead code removed: `models.Cell`, `RunResult.pl`, `RenderedCell.uses_sources`,
  `RunContext.overrides`, three unused imports, two unused `project` parameters
  (`3c2929b..1e120e7`).
- Done — SQL templates render in Jinja's sandbox, and a pydantic model in a template
  exposes only its fields, so compiling (and the LSP) can't run Python or read files
  through `config.parse_file` (`84e9239..64cc7f4`).
- Done — TUI catalog navigation (user-reported): leaving the Catalog tab keeps the dive,
  `1`–`5` jump to a tab from any mode, `Esc` leaves a sheet without popping, and a notebook
  switch on the Catalog tab shows the new catalog (`91cfea3..33dd7ac`).
- Done — Phase 0: every demo compiles offline and the sources demo runs in a clean temp
  copy (`0f95b4d`, `844042b`); import-linter contracts in `pyproject.toml`, with today's 12
  violations as the ignore list, gate every `uv run pytest` (`5219a6b..bdea6c4`).
- Done — Phase 1: any exception while rendering a template is a template error, exit 3,
  and the LSP publishes it as a diagnostic instead of crashing (`610adb8`, `1fbb936`).
- Done — Phase 1: composed config models are cached on their plugin `Config` classes;
  kitchen-sink compiles in ~6 ms, down from ~27 ms (`197fc26`, `93cbb99`), measured by
  `stress/bench_compile.py` (`129a2e1`).
- Done — the rest of Phase 1: a raising `render_context`/`after_render` hook is a template
  error naming its plugin, not a crash (`cb3ba12`, `f8de668`); append-mode sinks report
  the rows they inserted (`056ea6c`, `63fcacd`); reruns propagate only through cells that
  rerun (`9a25755`, `ef5edfe`); the TUI preview falls back to the cell's own sink
  (`0b8b7ef`, `791e4b5`); and, found on the way, a Postgres append-mode sink creates its
  table on the first run (`abdaa08`, `2a27359`). Phase 1 is complete.
- Done — Phase 3 (2026-10-31, branch `refactor/phase3-cell-protocol`): the runner owns
  the cell protocol and executors open one `EngineSession` per context
  (`ae62d25`, `ce14ad0`); failures name their statement and quote the cell's SQL
  (`6b6e65b`, `10871ba`); dead sessions reopen, stale temps drop, an expired BigQuery
  session retries once (`612588f`, `e2fc519`); `lands_output` (`1a44568`, `486d754`),
  `input_spec` (`9b9f01a`, `e5f7fb0`), per-cell `input.duckdb` rejected (`e5e1f3c`,
  `aff3f60`). Found on the way and fixed first: the Postgres executor's unqualified temp
  `DROP` dropped a real table named like a reffed cell (`aa7ad84`, `a2214c0`).
- Done — the two quick fixes found in Phase 3: a runtime error while landing a plain duckdb
  cell is its terminal statement's, found by running the query alone through
  `EngineSession.check` (`f90b2b0`, `0900172`), and Postgres context keys show the
  password as `***` (`d727e8b`, `2bd6f28`).
- Done — Phase 8 (2026-10-31, branch `feat/phase8-fingerprints`): fingerprints decide
  watch/TUI reruns, config edits included; `.quicksql/state.json` and `quicksql status`;
  one closing line per watch cycle; one compile per TUI save and at `watch` startup
  (`6b51e2e`, `37b8b98`).
- Done — state files moved to `~/.quicksql/state/`, one per notebook (2026-11-01, PR #4).
- Done — Phase 4 (2026-11-01, branch `refactor/phase4-registries`): a registry per
  notebook; decorators mark, `bootstrap.py` lists the builtins and loads rc/`--plugins`
  modules into the notebook's own registries; the TUI loads the rc at startup and on `o`;
  an edited rc reloads; the package `__init__`s are lazy and the core's ignore list is
  empty.
- Done — Phase 6 (2026-11-01, branch `refactor/phase6-capabilities`): executors declare
  their sqlglot `dialect` and, optionally, a catalog; `catalog.py` and the LSP name no
  engine; the conduit owns extension loading and previews; import-linter's ignore lists
  are empty and no module imports another's private names.
- Postponed — Phase 7 (2026-11-01): no notebook in the repo or its demos has a
  `quicksqlrc.py` yet, so trust waits until notebooks carrying one get shared.
- Done — Phase 9 (2026-11-01, branch `refactor/phase9-tui`): the TUI is a package, and
  `QsqlApp` keeps layout, key routing and the notebook's lifecycle; the run controller,
  the sheet surfaces and the catalog view are their own modules. One run at a time uses a
  session, and a replaced run stops between cells (`run_project(cancel=)`). The Data
  sheet follows a rerun, says when it holds a preview's first rows only, and keeps its
  dive across tabs; a catalog load from the previous notebook lands nowhere.
- Done — Phase 10 (2026-11-01, branch `refactor/phase10-deps`): a run's preview is plain
  columns and rows (`models.Preview`), so the runner imports no polars; `textual` is the
  `tui` extra. The sources demo compiles, runs and reports with both blocked from import.
- Next — Phase 7 when notebooks with rc files get shared; Phase 5 is optional. The
  agent-facing CLI beyond `run --json` is planned in `docs/agent-cli-plan.md`.

## Context

A code review and an architecture review of `feat/qsql-fable` at `46ec2f5` (2026-10-15)
found the design sound but its boundaries leaky: the core reads builtin plugins' fields
directly, engine knowledge sits in tables keyed by engine name, every executor
re-implements the cell protocol, registries are process-global, and run outcomes hide
failures.

A from-scratch rebuild was considered and rejected. It would throw away hard-won fixes —
the HUGEINT→DECIMAL cast for parquet, decimal256 normalization, the emulator retry
settings, watching the parent directory for atomic saves, the log-snapshot OOM fix, the
LSP's Jinja masking — and leave two codebases to maintain during the switch. Every change
below lands in place, one phase at a time, with the existing test suite as the safety net.

| Finding (2026-10-15 unless dated) | Evidence | Phase |
|---|---|---|
| Append-mode sinks report the table's total rows | `count(*)` after `INSERT` | 1 (fixed) |
| A Postgres append-mode sink fails on its first run: it never creates the table, unlike the DuckDB sink (2026-10-31) | reproduced: `Table with name … does not exist` | 1 (fixed) |
| TUI preview fallback assumes `data/<cell>.parquet` | ignores `output.dir` and other sinks | 1 (fixed) |
| A changed `autorun: false` cell still reruns its unchanged downstream | reproduced via `plan_rerun` | 1 (fixed) |
| Templates render unsandboxed; the LSP renders on file open | `''.__class__.__mro__` reachable; a template ran a shell command at compile time | 1 (fixed) |
| A non-template exception while rendering (`{{ 1/0 }}`, the sandbox's `range()` cap) crashes `compile` with a traceback and exit 1, not a template error and exit 3 (2026-10-30) | reproduced | 1 (fixed) |
| A plugin's `render_context` or `after_render` hook that raises crashes `compile` (traceback, exit 1) and the LSP's diagnostics (2026-10-31) | reproduced with a scratch plugin | 1 (fixed) |
| Composed config models rebuilt per cell | ~80% of compile time; 25 → 5 ms memoized | 1 (fixed) |
| Downstream of a failed cell runs on stale data and reports ok | reproduced, cross-context and in-session | 2 (fixed within a run) |
| Across watch reruns, a cross-context upstream that failed earlier is still read stale (2026-10-30) | reproduced with a reused `RunSession` | 2 (fixed) |
| DuckDB errors print as `FAIL a: ^` | reproduced | 2 (fixed) |
| DuckDB's `LINE 1:` error context shows the wrapper (`CREATE OR REPLACE TEMP TABLE "a" AS …`), not the cell's SQL (2026-10-30) | reproduced | 3 (fixed) |
| A plain DuckDB cell's runtime errors (a bad cast) surface while its sink lands the lazy view, so `LINE 1:` quotes the sink's `COPY` and `statement` is null (2026-10-31) | reproduced | 1 (fixed) |
| Postgres context keys embed the DSN, password included, and show in `explain`, the catalog and the reopen note (2026-10-31) | read | 1 (fixed) |
| A reffed Postgres cell replaced its temp with an unqualified `DROP TABLE IF EXISTS "name"`, which dropped a real table of that name on a session's first run (2026-10-31) | reproduced | 3 (fixed) |
| Cell protocol duplicated in all 4 executors; `sink_type == "none"` checks | read | 3 (fixed) |
| Per-cell `input.duckdb` is silently ignored | reproduced: ran in `:memory:` | 3 (fixed) |
| Dropped Postgres connections and expired BigQuery sessions go undetected | read | 3 (fixed) |
| `config.input` is hand-parsed in 12 places | grep | 3 (fixed), 5 |
| Process-global registries: rc plugins leak across notebooks; TUI `o` skips the new rc | read | 4 (fixed) |
| An edited rc never reloads in a long-lived TUI/LSP: the loader skips names already in `sys.modules` (2026-10-30) | read: `cli._load_plugin_module` | 4 (fixed) |
| An rc edited within the same second at the same size ran its stale `__pycache__` bytecode once the loader keyed modules on content (2026-11-01) | reproduced by the Phase 4 reload test | 4 (fixed) |
| `executors/`, `sinks/` and `plugins/__init__.py` import every implementation, so importing a contract (`plugins.base`) loads all builtins (2026-10-30) | read | 4 (fixed) |
| Unregistering the Input plugin breaks every compile (`AttributeError`) | reproduced | 5 |
| Validator names must be unique across all plugins (configs composed by inheritance) | read | 5 |
| Engine names hard-coded in `catalog.py` (12), `lsp/schema.py` (7), the LSP dialect map | grep | 6 (fixed) |
| Plugins, catalog, LSP and TUI import runner privates; 32 function-level imports | grep | 6 (fixed) |
| The CLI imports the runner's `_message`, and the catalog the Postgres executor's `_dsn` (2026-11-01) | AST scan | 6 (fixed) |
| Browsing a duckdb context whose input is `':memory:'` created a database file named `:memory:` in the notebook's directory (2026-11-01) | reproduced | 6 (fixed) |
| A Postgres `@catalog` target showed its password, left `$VAR`s unexpanded, and repeated a cell's own context as a second row (2026-11-01) | reproduced | 6 (fixed) |
| CLI commands auto-import `quicksqlrc.py`; the LSP never loads it | read | 7 |
| Config-only edits never rerun (documented limitation) | README, CLAUDE.md | 8 (fixed) |
| A TUI notebook switch (`o`) kept the previous notebook's `RunSession`: a rerun of `b` read the old notebook's temp `a` (2026-10-30) | reproduced | 9 (fixed) |
| `tui.py` is 1,304 lines, one class with 82 methods | `wc` | 9 (fixed) |
| A catalog load running across a notebook switch also cached its frame under the root's key, where the new notebook's own root load read it (2026-11-01) | reproduced by the Phase 9 test | 9 (fixed) |
| `textual` and `polars` are core dependencies | `pyproject.toml`, `runner.py` | 10 (fixed) |

## Target

- **The core** — parser, config, registry, render, compiler, graph, runner, conduit,
  models — knows no specific engine, sink, directive or UI, and reads only its own typed
  schema: `engine`, `input`, `output`, `depends_on`, `extensions`.
- **Extensions** — executors, sinks, readers, directive plugins — reach the core only
  through its contracts and declare capabilities (`dialect`, `lands_output`, catalog
  support) instead of being recognized by name.
- **One registry per notebook**, passed explicitly; built-ins come from one explicit list.
- **The runner owns** the cell protocol, cell outcomes (ok / failed / skipped) and
  fingerprints for change detection.
- **Front-ends** (CLI, watch, TUI, LSP) share one public API. import-linter enforces the
  layering on the current module layout; nothing moves into new packages.

## Phases (each ends green; test-first, conventional commits)

Sizes are relative: S, M, L.

**Phase 0 — safety net (S; done).**
- Done: `tests/test_demos.py` compiles every `demo/**/*.qsql` with network and database
  connections refused, and runs `demo/sources/sources.qsql` in a temp copy without a hand
  run's outputs, asserting every cell is ok and its output landed.
- Done: import-linter (dev dependency) with two contracts in `pyproject.toml` — core
  modules import no extension or front-end; extensions import neither the runner, the
  compiler nor any front-end — and today's 12 violations under `ignore_imports`, each
  commented with the phase that removes it. That list is the debt register: each phase
  deletes its entries, and Phase 6 ends with it empty. An entry matching no import is an
  error, and a module missing from every layer fails `tests/test_layering.py`.
  - The package `__init__`s and `base` modules are core; `sources.py` is an extension.
  - Grimp doesn't model the implicit parent-package import, so the eager package
    `__init__`s are recorded at their source: each `__init__`'s import of its
    implementations (10 entries, Phase 4), plus `compiler → bootstrap` (Phase 4) and
    `plugins.builtin → runner` (Phase 6).
  - import-linter sees modules, not names: front-ends importing runner privates is
    front-end → core, which the contracts allow, so it isn't on the list. Phase 6 checks
    it separately.
- Done: `tests/test_layering.py` runs `lint-imports`, so the contracts gate every
  `uv run pytest`.
- Baseline: `demo/kitchen-sink/kitchen-sink.qsql` compiled in ~23 ms (2026-10-30), 79% of
  it in `build_models`, called 8 times per compile.

**Phase 1 — quick fixes (S; independent red/green pairs; done).**
- Done: append-mode DuckDB and Postgres sinks report the `INSERT`'s own row count. Every
  write takes its count from its own statement's result, so the `count(*)` after it, a
  round trip for Postgres, is gone.
- Done: the TUI's `_preview_frame` falls back to the cell's own sink: its `ref_expr`, read
  through the conduit's cursor, not `data/<cell>.parquet`. Never through the sink's
  `prepare()`: a preview follows the cursor, and an `ATTACH` creates a missing database
  file or connects to a server. So a database sink previews once a run this session has
  attached it, and an effect-only cell says it lands nothing.
- Done: `plan_rerun` propagates only through cells that will rerun, which also stops it at
  an `autorun: false` cell mid-graph (`graph.downstream(..., through=)`). Phase 8's landed
  fingerprints keep this rule.
- Done, found on the way: a Postgres append-mode sink creates its table if missing, as the
  DuckDB sink does.
- Done: templates render in a `SandboxedEnvironment` subclass (`render._SqlSandbox`) where
  a pydantic model instance exposes only its fields. A plugin that contributes a model
  *class* still exposes its classmethods; the plugin-authoring guide says to contribute
  instances.
- Done: rendering reports any exception as a template error (exit 3), not only Jinja's
  own; a `QsqlError` raised inside a template passes through unchanged. Render and the
  runner share `errors.describe` for the message.
- Done: an exception from a plugin's `render_context` or `after_render` hook is the cell's
  template error, `plugin 'name' hook: Type: message`, exit 3, and an LSP diagnostic; a
  `QsqlError` passes through unchanged.
- Done: the composed models are cached on the tuple of plugin `Config` classes being
  composed (`config._compose_bases`). Keyed on the classes themselves, it stays correct
  when registries change and survives Phase 4 without a generation counter. Kitchen-sink
  compiles in ~6 ms, down from ~27 ms measured the same day (2026-10-31, quiet box).
  Optional, if compile time matters again, by profile: `render_sql` builds a sandbox per
  cell (~49% of what's left), `parse_text` loads YAML with the pure-Python loader though
  libyaml is installed (~31%), and `PluginRegistry.field_map()` is rebuilt 31 times per
  compile (~11%).
- Done: remove dead code: `models.Cell`, `RunResult.pl`, `RenderedCell.uses_sources`,
  `RunContext.overrides`, unused imports (`tempfile` in `runner.py`; `Ref`/`Source` in
  `lsp/analysis.py`, and `Merge`, `hashes_of`, `PluginRegistry` in three test files),
  unused `project` parameters (`_resolve_scope`, `relation_names`).

**Phase 2 — honest run outcomes (M; done).**
- Done: `RunResult.status`: `ok` | `failed` | `skipped`.
- Done: the runner skips cells whose upstream failed or was skipped, across `ref()` and
  `@depends_on` edges, transitively: `skipped: upstream 'a' failed`. Skipped cells bypass
  the run chain; `after_run` still receives them.
- Done: a cell that didn't come out ok leaves `session.materialized`, so an exact rerun
  re-includes it instead of reading its stale temp (Phase 3 also drops it).
- Done: README notes the behavior change; the CLI prints `skip`, the TUI `⊘`.
- Done: `error` is the message — `str(exc)` for quicksql and DuckDB errors, else
  prefixed with the exception type — and a separate `traceback` field keeps the
  traceback. The CLI and `RunEvent.line()` print the message, not the traceback's last
  line; executor errors no longer repeat the cell name. `ok` is a plain read-only
  property of `status`.
- Done: `RunSession` remembers each cell's last status, and exact reruns (watch/TUI)
  pull in any upstream whose last result wasn't ok, the way missing temps already are,
  so a cross-context upstream that failed in an earlier rerun is no longer read stale.
- Done: `RunResult.to_dict()`; `quicksql run --json [--rows N]` prints one document and
  no progress, for compile errors and other pre-run failures too; exit codes 1 = a cell
  failed, 3 = compile error or invalid selection, for every command (2 stays click's
  usage error). `RunEvent.to_dict()` waits for JSON watch events
  (`docs/agent-cli-plan.md`).

**Phase 3 — the runner owns the cell protocol (L; done).** As built, where it differs
from the plan below:
- Done: `Executor.open_session(config, ctx) -> EngineSession`, kept by the `RunSession`
  per context key. The session API is `execute(sql)`, `fetch(sql)` (rows as a Polars
  frame or pyarrow Table), `extract(sql, view, ctx)` (default: fetch and register on the
  conduit; `ConduitSession` makes a lazy temp view instead), `materialize(name, sql)`
  (returns the query that reads the temp back), `drop`, `alive`, `close`. `scoped=False`
  marks a cell that touches no temps, so BigQuery runs it as a plain job. The protocol is
  `runner.execute_cell`.
- Done: `RunResult.statement` and `statement 2 of 3:` in the message; `run --json`
  carries it. The `LINE 1:` quote cuts quicksql's wrapper (DuckDB and Postgres), not
  planned here but listed in the findings for this phase.
- Done: liveness as planned. BigQuery's expiry is recognized by its message ("Session
  ... has expired and is no longer available") and raised as `SessionLost`. A lost
  session takes every temp in its context, so before each cell the runner re-creates
  any same-context temp the cell reads that the run session no longer holds
  (`_restore_temps`; a no-op in a normal run).
- Debt: `duckdb_exec` imports the `conduit` module, not `ConduitSession`, to dodge the
  eager `executors/__init__` cycle; Phase 4's lazy `__init__`s remove the need.
- Tests: the existing executor tests keep their assertions; they call
  `runner.execute_cell` instead of `Executor.execute`, and patch `BigQuerySession`'s
  `_job_config` instead of the executor's.

As planned:
- Executors open one session per context with `execute(sql)`, `materialize(name, sql)`,
  `extract(sql_or_name) -> view`, `drop(name)`, `alive()` and `close()`. The runner
  implements effect-only / referenced-in-context / plain once — the
  `materialize`/`extract` split `docs/engine-context-plan.md` planned — and records which
  statement failed, completing Phase 2's structured error.
- `Sink.lands_output` replaces every `sink_type == "none"` check (four executors, the
  compiler).
- SQLite and Postgres sessions share one DB-API base. BigQuery keeps its own (scripts are
  never split) and reuses one client per context instead of creating one per cell. A
  BigQuery cell with no in-context refs still runs as one plain job; a session opens only
  for cells that use one.
- `conduit.py` is created here: the DuckDB conduit is one of the sessions. Phase 6 moves
  the remaining runner privates into it.
- `input_spec(config, engine)` replaces the 12 hand-parsed `(config.input or {}).get(...)`
  sites until Phase 5 types them.
- A DuckDB cell whose `input.duckdb` differs from the conduit's target is a compile error;
  today it silently runs in the conduit. ATTACH-based support is deferred.
- Session liveness, the risk `docs/engine-context-plan.md` named. `alive()` is a cheap
  local check (psycopg's `closed`/`broken`), never a round trip. The runner calls it at run
  start, before `_expand_missing_temps` fixes the cell list: a dead session is reopened
  and its temps leave `session.materialized`, so upstreams re-materialize. BigQuery
  session expiry can't be checked locally, so it is handled when a query fails: reopen,
  re-materialize, retry once. A session that dies mid-run fails its cell, and Phase 2
  skips the downstream.
- Tests first: a runner matrix (effect-only / referenced / plain × a fake session); the
  existing executor tests unchanged; a third-party sink with `lands_output = False`
  behaves like `none`; per-cell DuckDB input fails to compile; a dead fake session is
  reopened and its upstream re-materialized.
- Breaking: the executor contract. Update `docs/plugin-authoring.md`.

**Phase 4 — a registry per notebook (L; done).** As built, where it differs from the
plan below:
- Done: `registry.Registries` (plugins, executors, sinks, readers) with `add(*classes)`,
  `copy()` and `Registry.remove`. Adding the class a name already holds is a no-op;
  another class under that name is a duplicate. `registry.marked(module)` collects the
  decorated classes a module *defines*, in definition order.
- Done: `bootstrap.py` is the composition root: `BUILTIN_MODULES` (registration order
  unchanged from the old import order), `builtin_registries()` (a copy of a set built
  once), `load_plugin_module` and `registries_for(notebook, plugins)`, plus app-level
  `compile_file`/`compile_text` that supply registries. The core's
  `compiler.compile_text/compile_file` take `registries=` with no default, so the
  compiler imports no composition root.
- Done: the loader keys a `.py` module on its path and content, and runs it from the
  hashed bytes: Python's `__pycache__` is keyed on mtime and size, which a same-second
  edit can keep, and it served the old rc (found by the reload test). A module that
  fails to run isn't cached.
- Done: validators reach the registries through pydantic's validation context
  (`config.registries_of(info)`). `config.input_spec` became `Executor.input_spec`;
  the conduit reads duckdb's input with `executors.base.engine_input`.
- Done: `RunContext.registries`; the catalog's node builders, `make_sink`,
  `reader_for`, `render_sql` and `watcher.should_rerun` take registries. `QsqlApp` and
  the LSP's `Analyzer` take an optional `registries` (an embedding app, a test); the
  LSP compiles with the builtins until Phase 7.
- Done: `Project.overrides` stays, documented for `after_compile` hooks.
- Done: the package `__init__`s re-export only their base module, so the 11 Phase 4
  entries left import-linter's ignore list, and `duckdb_exec` imports `ConduitSession`
  directly (Phase 3's debt). Kitchen-sink still compiles in ~6 ms through
  `bootstrap.compile_file`, registries built per compile included.
- Tests: `conftest.py`'s `registries` and `add_plugin` fixtures replace the
  snapshot/restore fixture; `tests/test_bootstrap.py` holds the plan's tests.

As planned:
- A `Registries` object (plugins, executors, sinks, readers) per notebook, passed
  explicitly through compile, render and config. `Project` carries its `Registries`, so
  the runner, sinks, watcher, TUI and LSP get them from the project. This finishes the
  seam `config.py` already has (`plugins=` parameters).
- Decorators mark classes instead of registering them; built-ins come from one explicit
  list in an app-layer composition root, which import-linter classifies with the
  front-ends. The package `__init__`s stop importing their implementations.
- `--plugins` and `quicksqlrc.py` load through one shared loader (moved out of `cli.py`)
  into the notebook's registry; the TUI uses it at startup and on `o`. The loader keys
  modules on the rc's content hash, so an edited rc reloads in a long-lived TUI. The LSP
  stays rc-free until Phase 7.
- Hook participant lists are computed once per registry; `overriding()` re-sorts on every
  call today.
- Decide `Project.overrides` while reshaping `Project`: nothing in `src` reads it since
  `RunContext.overrides` went, but `after_compile` hooks receive the `Project`, so a
  plugin could. Keep it as a documented field or drop it with this phase's breaking
  changes.
- The autouse snapshot/restore fixture in `tests/conftest.py` becomes a per-test registry.
- Tests first: two notebooks with different rc plugins in one process don't see each
  other's directives; two rc files defining the same plugin name both load; `o` into a
  notebook with its own rc picks it up; editing the rc and recompiling picks up the
  change; loading an rc leaves the builtin base untouched.
- Breaking: plugin registration. rc files and `--plugins` keep working.

**Phase 5 — directives validated by their owner (L; optional).** Needs Phase 4. Its wins
(validator names, typed `input`, a core that compiles without the Input plugin) are
internal and nothing depends on it, so it goes last, if at all.
- The core owns and types `engine`, `input`, `output`, `depends_on` and `extensions`.
  Each executor validates its own `input.<name>` with an `Input` model; each sink
  validates its `output.*`.
- Each plugin's `Config` validates only its own keys. The resolved config is frozen.
  Typed access by model class is added (`cell.config[Vars]`), and attribute access
  (`cell.config.vars`) stays for good: the registry's field guard keeps directive keys
  unique across plugins, so it is unambiguous.
- Open decision: whether the decision hooks `resolve_engine`, `resolve_sink` and
  `collect_edges` survive once the core owns those fields. They exist so builtin
  directives could own them. Either way, update CLAUDE.md's "everything is a plugin".
- Deleted: `create_model` multi-inheritance, `_check_validator_names`, the Phase 1 cache,
  `input_spec`.
- Tests first: the core compiles with only core directives registered; two plugins may
  both name a validator `positive`; per-directive errors still aggregate per cell with
  line numbers; compile time stays at or below the Phase 1 number.
- Breaking: plugin config access, the biggest change for plugin authors. Update
  `docs/plugin-authoring.md`, the `emit_sql` demonstrator and the README's
  directive table.

**Phase 6 — capabilities and layering (M; done).** As built, where it differs from the
plan below:
- Done: `Executor.dialect`, the sqlglot dialect, declared by each builtin; `None` (the
  default) splits on generic SQL's tokens and gets no LSP syntax checks. Statement
  splitting, the compiler's single-statement check and the LSP read it; `_DIALECT` is gone.
- Done: the catalog capability is four optional executor methods returning
  `models.CatalogNode`s: `catalog(config, root)` (a context's tree), `catalog_target`
  (a `@catalog` entry; its row name is the context key a cell there would have),
  `catalog_table` (the LSP's columns) and `catalog_relations` (BigQuery's dotted
  FROM/JOIN names). The node builders moved from `catalog.py` into their executors, and
  the LSP's per-engine `_table_frame` branches and BigQuery relation logic with them. An
  engine without `catalog` is listed but not browsable; one without `catalog_target`
  takes no `@catalog` rows. Table leaves load `executors.base.field_path_frame`.
- Done: `conduit.py` holds `ENGINE`, `load_extension`, `ensure_extension` (loading once
  per run session), `preview` and `duckdb_field_paths`. The runner's `_message`, which
  the CLI imported, is `runner.error_message`; the plan's list missed it.
- Differs: `register_frame` stays in `executors.base`. The conduit imports the session
  contract to define `ConduitSession`, and `EngineSession.extract`'s default registers
  through it, so moving it would be an import cycle; it was never a runner private.
- Differs: `split_statements`/`statement_spans` stay in `executors.base`: Phase 4 made it
  a contract module whose package `__init__` loads no executor, so the compiler importing
  it is core → core, and the split is `Executor.split_statements`' default. `make_sink`
  moved into `config.py`, beside `resolve_sink_type`, dropping its function-level import.
- Done: both ignore lists are empty. `tests/test_layering.py` also fails when any module
  imports another module's private name, the separate check planned below, widened past
  the runner.
- Check: the engine names left outside their modules are `conduit.ENGINE` (the conduit is
  duckdb by design), config's and the Output directive's duckdb/parquet defaults, and the
  LSP's vocabulary and googlesql branches, which key on sqlglot dialect names.
- Kept: compiling imports no polars (the conduit and the duckdb executor import it
  lazily), and kitchen-sink compiles in 5.8 ms.
- Done, found on the way: a duckdb `':memory:'` context isn't browsable instead of
  creating that file (`f504874`), and a Postgres `@catalog` target reads like an input
  DSN: env vars expanded, shown as its context key, password hidden, one row with a
  cell's context (`b55faa5`).
- Tests: `tests/conftest.py`'s `tsql_engine`, an `mssql` engine written in T-SQL, is the
  scratch executor; its tests sit in the modules they exercise.

As planned:
- Executors declare `dialect`, replacing the engine-name-as-sqlglot-dialect convention and
  the LSP's `_DIALECT` map, and optionally a catalog capability, replacing
  `catalog._CONTEXT_BUILDERS`/`_CATALOG_TARGETS` and the engine branches in
  `lsp/schema.py`.
- `conduit.py` (created in Phase 3) takes over extension loading and its cache,
  `register_frame` and previews, replacing the runner privates that builtin plugins, the
  catalog, the LSP and the TUI import.
- `statement_spans`/`split_statements` and `make_sink` move into core modules, so the
  compiler imports no executor or sink module.
- import-linter's ignore list is empty; the Phase 0 pytest gate enforces it. import-linter
  can't see which names a module imports, so a separate check confirms no front-end
  imports a runner private.
- Tests first: a scratch executor with `dialect = "tsql"` splits statements, gets LSP
  syntax checks and appears in the catalog with no core edits.
- Check: no engine or sink name is hard-coded outside its own module.

**Phase 7 — trust for project code (S).** Needs Phase 4.
- Trust has two units, recorded in the user config directory by `quicksql trust [FILE]`:
  - the content hash of the notebook's `quicksqlrc.py` gates importing project code;
    editing the rc revokes it;
  - the notebook's directory gates the LSP's live schema lookups, which connect to the DSNs
    and projects a notebook names. Notebooks without an rc are covered too.
- Modules the rc imports aren't hashed; document it, as direnv does. `--plugins` is an
  explicit choice and needs no trust.
- The CLI and TUI refuse an untrusted rc with an error naming `quicksql trust`; silently
  skipping it would surface as confusing unknown-directive errors.
- The LSP loads a trusted rc, and runs live schema lookups only in trusted directories;
  otherwise it reports one diagnostic on line 1.
- Tests first: an untrusted rc is never imported from the CLI, TUI or LSP (checked by a
  side effect); trust survives restarts and an edit revokes it.
- Behavior change: existing rc users run `quicksql trust` once.

**Phase 8 — fingerprints and cell state (M; done).** As built, where it differs from the
plan below:
- Done: the watch baseline is the fingerprint the session last *ran* a cell with, or first
  saw it at (`RunSession.seen`, set by `see` at watch start and TUI load), not only the
  one its landed output was built from. Three cases differ, all on purpose:
  - a failed cell isn't retried on every save, only when its inputs change;
  - arming the TUI without running (`p`) reruns only what's edited afterwards;
  - an edited `autorun: false` cell reruns once its autorun is turned on.
- Done: the state file also seeds `RunSession.landed`. A cell whose upstream landed in an
  earlier session must record that upstream's real fingerprint, or `status` would call it
  stale. This still never skips a run.
- Done: a global-only field (not on cells) that affects results counts in every cell's
  fingerprint. Today none exist: `render_dir` and `catalog` don't affect results.
- Done: `status` adds `new` (never run) to ok / failed / skipped / stale; `status --json`
  reports compile errors as JSON, like `run --json`. The closing line for a save that
  reruns nothing is `nothing to rerun`, since an edited `autorun: false` cell is a change.
- Left: `RenderedCell.hash` (the body hash) no longer drives anything; tests build cells
  with it, so it stays until a cleanup.
- Changed after merge (2026-11-01): state files live under `~/.quicksql/state/`, one per
  notebook, keyed on its resolved path, instead of a shared `.quicksql/state.json` next
  to the notebooks (user-reported: the folder cluttered notebook directories). One file
  per notebook also removes the lost update between two notebooks' runs in one directory.
  `QSQL_HOME` moves `~/.quicksql`, user templates included; tests get their own.
- Changed after merge (2026-12-23): "no result caching" holds for the cells a run is asked
  for, no longer for their upstreams. `r`, `run -s` and `live run` leave out an upstream
  that's up to date (user-reported: a `ref()` reran everything above it each time);
  `ctrl+r` and `--fresh` run them all. Runs of the whole notebook still skip nothing.

As planned:
- Fields declare `affects_results` on `qfield`, the way they declare `qsql_merge` today:
  default true; `autorun`, `tags`, `catalog` and `render_dir` false. No Phase 5 needed.
- Each cell's fingerprint hashes its rendered SQL, engine and context, the config fields
  marked `affects_results`, and the *landed* fingerprints of its upstreams: those of the
  outputs it actually read. Hashing upstreams' current fingerprints would be wrong. Edit
  an `autorun: false` cell `a` and `b`'s fingerprint changes, so `b` reruns on `a`'s old
  output and is recorded fresh. When `a` reruns later, `b`'s fingerprint doesn't change
  again, so `b` keeps old-`a` data while reported fresh. The landed rule also covers
  Phase 1's `plan_rerun` fix.
- `.quicksql/state.json` (gitignored), written atomically after every run, one entry per
  notebook: each cell's last status and the fingerprint its landed output was built from.
- Watch and the TUI rerun a cell when its current fingerprint differs from the one its
  landed output was built from in this session, plus downstream — config edits included;
  toggling `autorun` or `tags` reruns nothing. This replaces body hashes and
  `config_only_changes`. The state file feeds `status` only: startup still runs every
  autorun cell (no caching).
- `quicksql status [--json]`: ok / failed / skipped / stale per cell, where stale means
  the landed output's fingerprint differs from the current one. Stale is relative to the
  notebook: source files and remote tables aren't fingerprinted; say so in `status`
  help.
- Every watch cycle ends with exactly one final status, including "no changes" and
  compile errors. The TUI compiles once per save (twice today) and `quicksql watch` once
  at startup (twice today).
- No result caching.
- Tests first: editing `output` or `vars` reruns under watch; toggling `autorun` doesn't;
  an upstream edit marks downstream stale until it reruns; after an edited
  `autorun: false` upstream is rerun by hand, its downstream is stale; each run writes the
  state file.
- Docs: drop the "config-only edits don't rerun" limitation from the README and CLAUDE.md.

**Phase 9 — split the TUI (L; done).** As built, where it differs from the plan below:
- Done: `tui.py` is the package `tui/`: `app.py` (`QsqlApp`: layout, key routing, the
  notebook's lifecycle, the cell list and detail tabs, the watch loop), `screens.py` (the
  picker and help), `runs.py` (`RunController`), `panes.py` (`SheetTable`, `Surface`,
  `DataPanes`), `catalog_view.py` (`CatalogView`) and `previews.py`. `QsqlApp` went from
  1,213 lines and 91 methods to 816 and 76, of which 14 are read-through properties and
  the run hooks the controller repaints through.
- Done: `RunController` owns the session, the results, the pending cells and the
  generation. One run at a time uses a session: a new run, a notebook switch or quitting
  cancels the run under way, which stops after its current cell (`run_project` takes a
  `cancel` check, asked between cells), and the next run's thread waits on a run lock; a
  run replaced while it waited does nothing. `RunController.connect` is the DuckDB handle
  that reads what the session landed (catalog, previews); the app's compile seam is
  public, `compile_notebook`.
- Done: the sheet verbs (move, mutate, filter, yank, the viewport reconcile) live on
  `Surface`, shared by the Data panes and the catalog view; a live filter remembers the
  surface it filters. `SheetTable` renders one Sheet into one DataTable, identity-cached
  per table, replacing the app's `_data_shown` slots.
- Done: the subtitle is one function of who has the keys, `QsqlApp.refresh_subtitle`;
  the surfaces keep their own and ask for a repaint.
- Done: the Data panes know whose preview they hold (`DataPanes.cell`). When that cell
  finishes in the current run, each pane's root is swapped for the fresh preview, cursor
  and hidden columns kept; derived sheets (freq, describe, a committed filter) stay
  snapshots. Browsing the Data tab already followed reruns, through the cell table's
  repaint re-highlighting the row; a test guards it.
- Differs: the 100-row preview is said, not lifted. A full preview makes a
  `Sheet(sample=100)`, which sort/filter/freq/describe carry, and its subtitle ends
  `first 100 rows only`; computing on the whole output stays out of scope.
- Done: leaving the Data tab keeps its dive, like the catalog's: it shows again while the
  same cell is selected, and Enter resumes it. Four tests that pinned the drop changed
  with the fix.
- Done: `CatalogView` bumps a generation and starts a fresh cache per notebook; a load
  carries both, and an older generation's push, refetch or error is dropped. Found on the
  way: such a load had also cached the old listing under the root's key. The run and
  catalog workers no longer use Textual's `exclusive`, which only flagged the old thread
  cancelled (and made `wait_for_complete` raise on it).
- Done: a failure's full message is logged only when it runs past one line.
- Differs: the pilot tests' assertions passed unchanged after each extraction, but 16
  call sites that drove moved privates (`_on_run_event`, `_run_gen`, `_apply_results`,
  `_catalog_cache`, `_refresh_data`) and 4 module patches now name their new homes. The
  app keeps `session`, `results`, `running`, `sheet_stack`, `panes`, `active_pane`,
  `split` and `catalog_stack` as read-through properties.

As planned:
- Extract from `QsqlApp` a pane/sheet controller (stacks, split, search, filter, yank), a
  run controller (one worker owns the `RunSession`; generation tags; cancellation between
  cells) and a catalog view. `QsqlApp` keeps layout and key routing.
- Fix the open issues from the 2026-07-25 TUI review on the way: the data sheet goes
  stale after a watch rerun; sort, filter, freq and describe work on the 100-row preview
  without saying so; runs and recompiles overwrite the subtitle; a replaced run still
  shares the session (Textual's `exclusive` only marks the old thread worker cancelled).
  Already fixed: per-notebook sessions and the per-cursor-move re-log, and catalog
  navigation (the dive survives tab switches; digit keys; `Esc`) (2026-10-30).
- Smaller issues found on the way: catalog loads carry no generation tag, so one still
  running across a notebook switch either lands on the new notebook's stack or fails with
  DuckDB's "Connection already closed" (no crash: the switch closes the old session); tag
  them like runs (`_run_gen`) in the catalog view's extraction. The Data tab still drops
  its dive when you leave it (it follows the selected cell). A single-line failure is logged twice, as the `FAILED` line and the full
  message block (log the block only for multi-line messages).
- Tests first: the existing pilot tests pass unchanged after each extraction; one new
  test per fixed issue; `/verify` in tmux after each step.

**Phase 10 — dependencies (S; done).** As built, where it differs from the plan below:
- Done: `RunResult.preview` is a `models.Preview` (`columns`, `rows`, `height`,
  `column(name)`), what `conduit.preview` fetches from DuckDB; an effect-only cell's is
  empty. The runner imports no polars. The TUI builds its frame in `tui.previews.frame_of`
  from the same fetched rows the runner's frame was built from, and `run --json` reads the
  rows as they are.
- Done: `textual` is the `tui` extra; the dev group keeps it, as it keeps pygls, so the
  TUI tests run by default. `quicksql tui` without it prints "the TUI needs the 'tui'
  extra: pip install 'quicksql[tui]'" and exits 1; an ImportError of anything else still
  raises.
- Differs: the SQLite and Postgres executors already imported polars lazily
  (`DbApiSession.fetch`, the catalog builders), so nothing changed there. Polars stays a
  dependency, imported where frames are built: the TUI and `sheet.py`, `catalog.py` and
  `lsp/schema.py`, extraction (`DbApiSession.fetch`, `register_frame`) and the executors'
  catalog builders.
- Done: `tests/test_demos.py` runs the sources demo's compile, list, explain,
  `run --json --rows 2` and status in a subprocess with polars and textual blocked;
  `tests/test_cli.py` checks the install hint.
- Measured: `quicksql run` of a one-cell DuckDB notebook, median of 7, went from 482 ms
  to 377 ms with polars no longer loaded.
- Breaking: `RunResult.preview` is a `Preview`, not a Polars frame; `quicksql tui` needs
  `quicksql[tui]`.

As planned:
- Previews leave the core as columns plus rows; the TUI builds its own Polars frames.
- `textual` moves to a `tui` extra; `quicksql tui` prints an install hint without it.
- Polars remains only where frames are built (the TUI, and SQLite/Postgres extraction)
  until those move to Arrow, which is decided separately. The SQLite and Postgres
  executors import it lazily; today they import it at module top.
- Tests first: with `textual` and `polars` blocked from import, the sources demo compiles
  and runs.

## Sequencing

Phase 1 can interleave with anything, and each item is its own branch.
- 0 before 3, the first L.
- 2 before 3 (statement attribution needs the runner to own statement execution) and
  before 8 (fingerprints record outcomes).
- 3 and 4 before 6; 4 before 7 and 5.
- 9 after 2 and 8; 10 last; 5 is optional.

Suggested order: 0, 1, 2, 3, 8, 4, 6, 7, 9, 10, then 5 if still wanted. Work lands as
one focused change at a time, each on its own worktree branch.

## Risks

- **Plugin API breaks** in Phases 3, 4 and 5. Pre-1.0 with no known third-party plugins;
  each phase updates `docs/plugin-authoring.md`, the demonstrators, the README and
  CLAUDE.md in the same change.
- **User-visible behavior changes:** skipped downstream (2, landed and in the README),
  exit code 3 (2), per-cell DuckDB input rejected (3), rc trust (7), config edits rerun
  (8). Each is noted in the README when it lands.
- **Phase 5 touches every config read.** Attribute access stays, so it can land plugin by
  plugin.
- **Fingerprints** can miss reruns or report false staleness. Caching stays out of scope,
  `status` shows why a cell is stale, and a property test checks the fingerprint changes
  exactly when an `affects_results` input or an upstream's landed fingerprint does.
- **TUI regressions** in Phase 9: pilot tests plus `/verify` after each extraction.
- **Memory:** run the full suite under `systemd-run --user --scope -p MemoryMax=3G`
  (CLAUDE.md gotchas).

## Explicitly out of scope

- A from-scratch rewrite, or moving modules into `core/` and `ext/` packages;
  import-linter enforces the layering on the current layout.
- The agent-facing CLI beyond `run --json` and `status`: `check`, `catalog`,
  `status --wait`, JSON watch events and a Claude Code skill for notebooks. Planned in
  `docs/agent-cli-plan.md`; Phases 2 and 8 lay its foundations.
- An MCP server.
- pluggy. It fits about half of today's hooks; revisit only if pip-installable
  third-party plugins become a goal.
- ATTACH-based per-cell DuckDB contexts, parallel scheduling, result caching and
  ephemeral BigQuery intermediates (Phase 4 of `docs/engine-context-plan.md`).

## Verification

- After every phase: `uv run pytest`, and with `docker compose up -d --wait`,
  `uv run --extra postgres --extra bigquery pytest -m "not network"`, both under the
  memory cap.
- The Phase 0 demo test stays green throughout.
- `demo/kitchen-sink/kitchen-sink.qsql` compile time: ~23 ms baseline, at most 6 ms after
  Phase 1. Measured by a benchmark script, not asserted in pytest.
- Mechanical checks: no `sink_type == "none"` after Phase 3; no `(config.input or {})`
  outside `input_spec` after Phase 3; import-linter passes with an empty ignore list, and
  no module outside the runner imports a runner private, after Phase 6.
- `/verify` (the TUI in tmux) after Phases 2, 8 and 9; the kitchen-sink notebook against
  the demo stack (ports 5433/9051) after Phases 3 and 9.
