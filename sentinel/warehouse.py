"""The warehouse behind Sentinel: one small interface, several engines ("any warehouse out").

    duckdb:path/to/file.duckdb      the default (also: a bare path ending in .duckdb)
    sqlite:path/to/file.db          zero-install alternative (also: a bare path ending in .db or .sqlite)
    bigquery:project.dataset        documented stub: the interface is here, the engine is not wired

Every engine is used the same way: short sessions (open, work, close) so the sink loader and the control tower can share one file.
"""
from __future__ import annotations

import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

from .sink import DatabaseLocked, duckdb_opener, transaction  # noqa: F401  (DatabaseLocked re-exported for callers)
from .sqlutil import run_script, to_sqlite

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_URL = "duckdb:" + str(ROOT / "data" / "sentinel.duckdb")


def parse_url(url: str) -> tuple[str, str]:
    u = (url or "").strip()
    if not u:
        return "duckdb", str(ROOT / "data" / "sentinel.duckdb")
    for scheme in ("duckdb", "sqlite", "bigquery"):
        if u.lower().startswith(scheme + ":"):
            return scheme, u[len(scheme) + 1:]
    if u.lower().endswith((".db", ".sqlite", ".sqlite3")):
        return "sqlite", u
    return "duckdb", u


def sqlite_opener(path, read_only: bool = False, retries: int = 40, delay: float = 0.1):
    @contextmanager
    def open_():
        conn, last = None, None
        for _ in range(retries):
            try:
                conn = sqlite3.connect(str(path), isolation_level=None, timeout=5)      # autocommit: we issue our own BEGIN / COMMIT
                break
            except sqlite3.OperationalError as e:
                last = e
                time.sleep(delay)
        if conn is None:
            raise DatabaseLocked(f"{path}: {last}")
        try:
            yield conn
        finally:
            conn.close()
    return open_


class Warehouse:
    """Open, read and write the Sentinel tables on any supported engine."""

    def __init__(self, url: str | None = None):
        self.url = url or DEFAULT_URL
        self.kind, self.path = parse_url(self.url)
        if self.kind == "bigquery":
            raise NotImplementedError(
                "BigQuery is a documented adapter stub. Implement Warehouse.session() with google-cloud-bigquery and the same table layout "
                "(sql/schema.sql); the analysis code only needs the tables. DuckDB and SQLite work today.")

    # ---- connections ---------------------------------------------------------------------------------------------------------
    def _open(self, write: bool):
        if self.kind == "sqlite":
            return sqlite_opener(self.path)()
        return duckdb_opener(self.path, read_only=not write)()

    @contextmanager
    def session(self, write: bool = False):
        with self._open(write) as conn:
            yield conn

    @contextmanager
    def tx(self):
        """A read-write session wrapped in one transaction (commits on success, rolls back on error)."""
        with self._open(True) as conn:
            with transaction(conn):
                yield conn

    def exists(self) -> bool:
        return Path(self.path).exists()

    def ensure_schema(self):
        from .sink import ROOT as SINK_ROOT
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        with self._open(True) as conn:
            run_script(conn, (SINK_ROOT / "sql" / "schema.sql").read_text())
            run_script(conn, (SINK_ROOT / "sql" / "views_duckdb.sql").read_text(), to_sqlite if self.kind == "sqlite" else None)

    # ---- reading ---------------------------------------------------------------------------------------------------------------
    def frames(self):
        """(frames, summary, error): the same DataFrames the file reader produces. An empty or missing database is an empty state, not a crash."""
        from .dbsource import db_summary, load_live_db
        from .reconcile import load_live
        import tempfile
        try:
            with self.session() as conn:
                return load_live_db(conn), db_summary(conn), None
        except Exception as e:
            if not any(w in str(e).lower() for w in ("no such table", "does not exist", "catalog error", "unable to open", "no such file", "cannot open", "not exist")):
                raise
            return load_live(tempfile.mkdtemp()), None, "The warehouse has no tables yet. Start the sink loader (python tools/run_sink.py) or load demo data (python tools/seed_demo.py)."

    def table_rows(self, table: str, where: str = "", params: tuple = ()) -> list[dict]:
        with self.session() as conn:
            cur = conn.execute(f"SELECT * FROM {table} {where}", params)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]

    def describe(self) -> dict:
        return dict(kind=self.kind, path=self.path, url=f"{self.kind}:{self.path}", exists=self.exists())


def bulk_insert(conn, table: str, columns: list[str], rows, chunk: int = 2000, ignore: bool = True):
    """Insert many rows inside the caller's transaction. INSERT OR IGNORE keeps repeated seeding idempotent on keyed tables."""
    verb = "INSERT OR IGNORE" if ignore else "INSERT"
    sql = f"{verb} INTO {table} ({', '.join(columns)}) VALUES ({', '.join('?' * len(columns))})"
    batch, n = [], 0
    for r in rows:
        batch.append(r)
        if len(batch) >= chunk:
            conn.executemany(sql, batch); n += len(batch); batch = []
    if batch:
        conn.executemany(sql, batch); n += len(batch)
    return n
