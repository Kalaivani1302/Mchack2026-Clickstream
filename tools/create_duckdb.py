#!/usr/bin/env python3
"""Create the Sentinel DuckDB database: tables, views, optional data, and a self-check.

    pip install duckdb
    python tools/create_duckdb.py                       # empty database at data/sentinel.duckdb
    python tools/create_duckdb.py --load-samples        # plus the 22 sample events
    python tools/create_duckdb.py --load-live           # plus what the gateway has logged in data/live
    python tools/create_duckdb.py --recreate            # delete the file first, then build

Safe to re-run: tables use IF NOT EXISTS and views are dropped and recreated.
"""
from __future__ import annotations

import argparse
import re
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from sentinel.sqlutil import StepError, run_script, split_sql  # noqa: E402,F401

SCHEMA, VIEWS = ROOT / "sql" / "schema.sql", ROOT / "sql" / "views_duckdb.sql"


def objects(*sql_texts: str) -> tuple[list[str], list[str]]:
    t = "\n".join(sql_texts)
    return (re.findall(r"CREATE TABLE IF NOT EXISTS (\w+)", t), re.findall(r"CREATE VIEW (\w+)", t))


def create_database(conn, with_samples=False, live_dir=None, translate=None, say=print) -> dict:
    """Build everything on an open connection (DuckDB, or SQLite in the tests). Returns object counts."""
    schema, views = SCHEMA.read_text(), VIEWS.read_text()
    say("1. Creating tables ...")
    run_script(conn, schema)
    say("2. Creating views ...")
    run_script(conn, views, translate)
    from sql.load_jsonl import load_samples as load_rows, snapshot_live
    if with_samples:
        say("3. Loading the sample events ...")
        n = load_rows(conn, ROOT / "data" / "samples")
        say("   loaded rows: " + ", ".join(f"{k} {v}" for k, v in n.items() if v))
    if live_dir:
        say(f"3. Loading the gateway's live logs from {live_dir} ...")
        tmp = snapshot_live(live_dir, tempfile.mkdtemp(prefix="sentinel-snap-"))
        n = load_rows(conn, tmp)
        say("   loaded rows: " + ", ".join(f"{k} {v}" for k, v in n.items() if v))
    say("4. Self-check ...")
    tables, vws = objects(schema, views)
    counts = {}
    for name in tables + vws:
        try:
            counts[name] = conn.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
        except Exception as e:
            raise StepError(f"{name} cannot be queried: {type(e).__name__}: {e}") from None
    say(f"   {len(tables)} tables and {len(vws)} views are present and queryable")
    return counts


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=str(ROOT / "data" / "sentinel.duckdb"))
    ap.add_argument("--load-samples", action="store_true")
    ap.add_argument("--load-live", nargs="?", const=str(ROOT / "data" / "live"), metavar="DIR", help="default: data/live")
    ap.add_argument("--recreate", action="store_true", help="delete the database file first")
    a = ap.parse_args(argv)
    try:
        import duckdb
    except ImportError:
        print("DuckDB is not installed. Run:  pip install duckdb")
        return 2
    db = Path(a.db)
    db.parent.mkdir(parents=True, exist_ok=True)
    if a.recreate and db.exists():
        db.unlink()
        print(f"deleted {db}")
    print(f"DuckDB {duckdb.__version__}, database file: {db}\n")
    try:
        conn = duckdb.connect(str(db))
    except Exception as e:
        print(f"Cannot open {db}: {e}\n\nDuckDB allows ONE process to write a database file. Close anything else that has it open "
              "(the sink loader, a notebook, the DuckDB shell) and try again.")
        return 1
    try:
        counts = create_database(conn, a.load_samples, a.load_live)
    except StepError as e:
        print(f"\nFAILED: {e}")
        return 1
    finally:
        conn.close()
    print("\nRows now:", ", ".join(f"{k} {v}" for k, v in counts.items() if v) or "none yet (empty database)")
    print(f"\nDone. Open it with:\n  python -c \"import duckdb; c = duckdb.connect(r'{db}', read_only=True); print(c.sql('SELECT * FROM v_loss_incidents'))\"")
    print("or the DuckDB shell:  duckdb " + str(db))
    return 0


if __name__ == "__main__":
    sys.exit(main())
