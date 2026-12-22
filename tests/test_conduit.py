import json
import os
import subprocess
import sys
from datetime import datetime

import duckdb
import pytest

from quicksql.bootstrap import compile_text
from quicksql.conduit import ConduitSession, landed_relation, read_landed
from quicksql.runner import run_project


def test_read_landed_reads_a_parquet_output_back_as_a_preview(tmp_path, registries) -> None:
    project = compile_text(
        "-- @cell a\nSELECT range AS x FROM range(5);\n", root=tmp_path, registries=registries
    )
    assert run_project(project)[0].ok
    conn = duckdb.connect()
    head = read_landed(conn, landed_relation(project, "a"), limit=2)
    assert head is not None and head.columns == ("x",) and head.rows == ((0,), (1,))


def test_read_landed_is_none_for_an_output_never_landed(tmp_path, registries) -> None:
    project = compile_text("-- @cell a\nSELECT 1 AS x;\n", root=tmp_path, registries=registries)
    assert read_landed(duckdb.connect(), landed_relation(project, "a"), limit=5) is None


def test_an_effect_only_cell_has_no_landed_relation(tmp_path, registries) -> None:
    project = compile_text(
        "-- @cell a\n-- @output: {type: none}\nSELECT 1 AS x;\n", root=tmp_path,
        registries=registries,
    )
    assert landed_relation(project, "a") is None


def test_a_database_output_reads_only_where_its_database_is_attached(
    tmp_path, registries
) -> None:
    project = compile_text(
        "-- @cell a\n-- @output: {type: duckdb}\nSELECT 1 AS x;\n", root=tmp_path,
        registries=registries,
    )
    assert run_project(project)[0].ok
    # a fresh connection hasn't ATTACHed the sink's file, and read_landed never does
    assert read_landed(duckdb.connect(), landed_relation(project, "a"), limit=5) is None


def test_a_select_run_for_effect_leaves_the_connection_free() -> None:
    """duckdb 2 refuses other work on a connection with a partly read result,
    so a setup SELECT mustn't leave one for the next preview or register."""
    conn = duckdb.connect()
    ConduitSession(conn).execute("SELECT * FROM range(100000)")
    assert conn.sql("SELECT 1").fetchall() == [(1,)]


def test_a_select_run_for_effect_runs_to_its_last_row() -> None:
    sql = "SELECT CASE WHEN range = 99999 THEN error('late') END FROM range(100000)"
    with pytest.raises(duckdb.Error, match="late"):
        ConduitSession(duckdb.connect()).execute(sql)


def test_a_time_zone_column_previews_without_the_systems_zones(tmp_path) -> None:
    """duckdb hands a TIMESTAMPTZ to Python through zoneinfo, which on Windows
    or a slim image has only the zones of the tzdata package. An empty
    PYTHONTZPATH hides this system's."""
    (tmp_path / "a.qsql").write_text(
        "-- @cell a\nSELECT TIMESTAMPTZ '2026-01-02 03:04:05+00' AS t;\n"
    )
    done = subprocess.run(
        [sys.executable, "-c", "from quicksql.cli import app; app()",
         "run", "a.qsql", "--json", "--rows", "1"],
        cwd=tmp_path, capture_output=True, text=True, timeout=120,
        env={**os.environ, "PYTHONTZPATH": ""},
    )
    assert done.returncode == 0, done.stdout + done.stderr
    [cell] = json.loads(done.stdout)["cells"]
    [[value]] = cell["preview"]["rows"]
    assert datetime.fromisoformat(value) == datetime.fromisoformat("2026-01-02T03:04:05+00:00")
