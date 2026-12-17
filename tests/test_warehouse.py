"""The warehouse abstraction: URL parsing, schema, sessions and transactions on SQLite; the DuckDB path through a shim; BigQuery is an honest stub."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"

import sqlite3
import sys
import tempfile
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from sentinel.warehouse import Warehouse, bulk_insert, parse_url  # noqa: E402


def tmpdb(ext="db"):
    return str(Path(tempfile.mkdtemp()) / f"w.{ext}")


def test_urls_choose_the_engine():
    assert parse_url("duckdb:/x/y.duckdb") == ("duckdb", "/x/y.duckdb") and parse_url("sqlite:/x/y.db") == ("sqlite", "/x/y.db")
    assert parse_url("/x/y.db")[0] == "sqlite" and parse_url("/x/y.duckdb")[0] == "duckdb" and parse_url("")[0] == "duckdb"
    assert parse_url("C:\\data\\w.sqlite")[0] == "sqlite"


def test_schema_creates_every_table_and_working_views_on_sqlite():
    wh = Warehouse("sqlite:" + tmpdb())
    wh.ensure_schema(); wh.ensure_schema()                                                # idempotent
    with wh.session() as c:
        names = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type IN ('table','view')")}
        for t in ("manifest", "raw_events", "kafka_log", "gateway_attempts", "consent_log", "loader_state", "trust_history", "alerts", "proposed_actions",
                  "suppressed_subjects", "audience_exports", "schema_fixes", "action_audit", "v_event_state", "v_loss_incidents"):
            assert t in names, t
        assert c.execute("SELECT COUNT(*) FROM v_event_state").fetchone()[0] == 0           # the DuckDB-only function was translated, so the views query


def test_empty_or_missing_warehouse_is_an_empty_state_not_a_crash():
    wh = Warehouse("sqlite:" + tmpdb())
    frames, summary, err = wh.frames()                                                    # file does not exist yet: sqlite creates it, tables are missing
    assert summary is None and "no tables yet" in err and len(frames["warehouse"]) == 0
    wh.ensure_schema()
    frames, summary, err = wh.frames()
    assert err is None and summary["raw_events"] == 0


def test_transactions_commit_or_roll_back_as_a_unit():
    wh = Warehouse("sqlite:" + tmpdb()); wh.ensure_schema()
    cols = ["subject_hash", "suppressed_at", "reason"]
    with wh.tx() as c:
        assert bulk_insert(c, "suppressed_subjects", cols, [("a", "2026-01-01 00:00:00", "t"), ("b", "2026-01-01 00:00:00", "t")]) == 2
    try:
        with wh.tx() as c:
            bulk_insert(c, "suppressed_subjects", cols, [("c", "2026-01-01 00:00:00", "t")])
            raise RuntimeError("boom")
    except RuntimeError:
        pass
    assert sorted(r["subject_hash"] for r in wh.table_rows("suppressed_subjects")) == ["a", "b"]       # the failed unit left nothing behind
    with wh.tx() as c:
        bulk_insert(c, "suppressed_subjects", cols, [("a", "2026-02-02 00:00:00", "again")])           # keyed insert is idempotent
    assert len(wh.table_rows("suppressed_subjects")) == 2


def test_the_duckdb_path_uses_the_waiting_opener_and_read_only_for_reads():
    calls = []

    def connect(path, read_only=False):
        calls.append(read_only)
        return sqlite3.connect(path, isolation_level=None)
    sys.modules["duckdb"] = types.SimpleNamespace(connect=connect)
    try:
        wh = Warehouse("duckdb:" + tmpdb("duckdb"))
        wh.ensure_schema()
        with wh.session() as c:
            c.execute("SELECT 1")
        with wh.tx() as c:
            c.execute("SELECT 1")
        assert calls == [False, True, False]                                              # schema (write), a read session, a transaction (write)
    finally:
        sys.modules.pop("duckdb", None)


def test_bigquery_is_an_honest_stub():
    try:
        Warehouse("bigquery:proj.ds")
        raise AssertionError("should not construct")
    except NotImplementedError as e:
        assert "stub" in str(e) and "DuckDB and SQLite work today" in str(e)


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for n, f in tests:
        try:
            f(); print(f"PASS  {n}")
        except Exception as e:
            import traceback; failed += 1; print(f"FAIL  {n}: {type(e).__name__}: {e}"); traceback.print_exc()
    print(f"\n{len(tests) - failed}/{len(tests)} passed")
    sys.exit(1 if failed else 0)
