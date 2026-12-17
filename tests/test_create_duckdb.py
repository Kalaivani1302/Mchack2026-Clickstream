"""Tests the DuckDB creation script's logic. The engine here is SQLite (with the one DuckDB-only function translated), because DuckDB
could not be installed where this was written. If `duckdb` IS installed, the last tests also run the real thing."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"

import json
import re
import sqlite3
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT)); sys.path.insert(0, str(ROOT / "tools")); sys.path.insert(0, str(ROOT / "tests"))
import create_duckdb as cd  # noqa: E402

tr = lambda sql: re.sub(r"date_diff\('millisecond',\s*([\w.]+),\s*([\w.]+)\)\s*/\s*1000\.0", r"((julianday(\2) - julianday(\1)) * 86400.0)", sql)
quiet = lambda *a, **k: None


def test_statement_splitter_ignores_semicolons_in_comments_and_quotes():
    sql = "-- a; comment\nCREATE TABLE t (a VARCHAR DEFAULT 'x;y'); -- tail; here\nINSERT INTO t VALUES ('a--b;c');\n/* none */ SELECT 1"
    assert cd.split_sql(sql) == ["CREATE TABLE t (a VARCHAR DEFAULT 'x;y')", "INSERT INTO t VALUES ('a--b;c')", "/* none */ SELECT 1"]
    n = len(cd.split_sql(cd.SCHEMA.read_text()))
    assert n == len(re.findall(r"^(?:CREATE|DROP)\b", cd.SCHEMA.read_text(), flags=re.M))                    # every statement found, none merged
    assert cd.objects(cd.SCHEMA.read_text(), cd.VIEWS.read_text())[0].__len__() == 18 and len(cd.objects(cd.SCHEMA.read_text(), cd.VIEWS.read_text())[1]) == 8


def test_empty_database_has_every_table_and_view_queryable():
    c = sqlite3.connect(":memory:")
    counts = cd.create_database(c, translate=tr, say=quiet)
    assert len(counts) == 26 and all(v == 0 for v in counts.values()), {k: v for k, v in counts.items() if v}     # no sample data unless asked for


def test_samples_load_and_the_views_answer():
    c = sqlite3.connect(":memory:")
    counts = cd.create_database(c, with_samples=True, translate=tr, say=quiet)
    assert (counts["manifest"], counts["raw_events"], counts["bronze_events"], counts["quarantine"]) == (22, 18, 15, 2)
    assert counts["v_event_state"] == 22 and counts["v_missing_events"] == 5
    assert dict(c.execute("SELECT state, COUNT(*) FROM v_event_state GROUP BY state").fetchall()) == {"landed": 17, "missing": 5}


def test_running_twice_changes_nothing_and_a_broken_statement_is_named():
    c = sqlite3.connect(":memory:")
    first = cd.create_database(c, with_samples=True, translate=tr, say=quiet)
    assert cd.create_database(c, with_samples=True, translate=tr, say=quiet) == first
    try:
        cd.run_script(c, "SELECT 1;\nINSERT INTO no_such_table VALUES (1);")
        raise AssertionError("should have failed")
    except cd.StepError as e:
        assert "no_such_table" in str(e) and "INSERT INTO no_such_table" in str(e)                           # says WHICH statement failed


def test_a_database_can_be_built_from_the_gateways_live_logs():
    from test_live import Env, campaign
    from sentinel.live import LiveStore, live_report
    env = Env()
    try:
        client, orders = campaign(env)
        c = sqlite3.connect(":memory:")
        cd.create_database(c, live_dir=env.tmp.name, translate=tr, say=quiet)
        as_of = c.execute("SELECT as_of FROM recon_settings").fetchone()[0]
        py = live_report(LiveStore(env.tmp.name), now=as_of, grace_s=60)["rec"]["summary"]
        sql = dict(c.execute("SELECT state, COUNT(*) FROM v_event_state GROUP BY state").fetchall())
        assert sql.get("missing", 0) == py["missing"] == len(client.outbox) > 0                              # the rate-limited purchases
        assert sql.get("landed", 0) + sql.get("delayed", 0) == py["landed"] + py["delayed"]
        assert c.execute("SELECT COUNT(*) FROM manifest").fetchone()[0] == py["expected"]
        inc = c.execute("SELECT cause_code, events FROM v_loss_incidents").fetchall()
        assert inc == [("RATE_LIMIT", len(client.outbox))]
    finally:
        env.close()


def test_without_duckdb_installed_the_script_says_how_to_fix_it():
    try:
        import duckdb  # noqa: F401
        return
    except ImportError:
        pass
    r = subprocess.run([sys.executable, str(ROOT / "tools" / "create_duckdb.py")], capture_output=True, text=True)
    assert r.returncode == 2 and "pip install duckdb" in r.stdout


def test_native_duckdb_when_installed():
    try:
        import duckdb
    except ImportError:
        return                                                    # not installed here: this is the one path that was never run
    import tempfile
    db = str(Path(tempfile.mkdtemp()) / "t.duckdb")
    r = subprocess.run([sys.executable, str(ROOT / "tools" / "create_duckdb.py"), "--db", db, "--load-samples", "--recreate"], capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr
    con = duckdb.connect(db, read_only=True)
    exp = json.loads((ROOT / "data" / "samples" / "expected_states.json").read_text())["states"]
    assert dict(con.execute("SELECT CAST(event_id AS VARCHAR), state FROM v_event_state").fetchall()) == {k: v["state"] for k, v in exp.items()}
    assert con.execute("SELECT COUNT(*) FROM v_campaign_channel_funnel").fetchone()[0] == 4
    con.close()
    holder = duckdb.connect(db)                                   # one writer at a time: a second writer must get a clear message
    r = subprocess.run([sys.executable, str(ROOT / "tools" / "create_duckdb.py"), "--db", db], capture_output=True, text=True)
    holder.close()
    assert r.returncode == 1 and "ONE process" in r.stdout


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for n, f in tests:
        try:
            f(); print(f"PASS  {n}")
        except Exception as e:
            import traceback; failed += 1; print(f"FAIL  {n}: {type(e).__name__}: {e}"); traceback.print_exc()
    try:
        import duckdb; eng = "SQLite + native DuckDB"
    except ImportError:
        eng = "SQLite only (DuckDB not installed: the native path was NOT run)"
    print(f"\n{len(tests) - failed}/{len(tests)} passed   engine: {eng}")
    sys.exit(1 if failed else 0)
