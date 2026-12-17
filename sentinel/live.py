"""Live control tower view over the gateway's stage logs (what the mobile app actually produced)."""
from __future__ import annotations

import json
import urllib.request

import pandas as pd

from .decide import live_bronze, loyalty_integrity, offer_conversion, release_status
from .journey import affected, registry
from .reconcile import load_live, reconcile


class LiveStore:
    """Duck-types the parts of Store that drift detection, fix proposal and repair need."""

    def __init__(self, data_dir=None, db_open=None):
        """Read from a folder of gateway logs, or (db_open) from a database: db_open() returns a context manager yielding a connection."""
        self.dir, self.db_open, self.registry, self.coerce_rules = data_dir, db_open, registry(), {}
        self.db_error = None
        self.audit, self.replay_log, self._c = [], [], {}
        self.impact_fn = lambda et, field: affected([et])
        self.reload()

    @classmethod
    def from_frames(cls, st: dict, summary: dict | None = None, fixes=()):
        """Build a store from frames that were already read from the warehouse, replaying the repairs people approved earlier."""
        from .livefix import restore_fix
        self = cls.__new__(cls)
        self.dir, self.db_open, self.registry, self.coerce_rules, self.db_error = None, None, registry(), {}, None
        self.audit, self.replay_log, self._c = [], [], {}
        self.impact_fn = lambda et, field: affected([et])
        self.st, self.summary = st, summary
        for fx in fixes:
            restore_fix(self, fx)
        return self

    def set_dir(self, path):
        self.dir = path

    @classmethod
    def from_duckdb(cls, path):
        from .sink import duckdb_opener
        return cls(db_open=duckdb_opener(path, read_only=True))

    def reload(self):
        if self.db_open is not None:
            from .dbsource import db_summary, load_live_db
            self.db_error = None
            try:
                with self.db_open() as conn:
                    self.st, self.summary = load_live_db(conn), db_summary(conn)
            except Exception as e:
                if not any(w in str(e).lower() for w in ("no such table", "does not exist", "catalog error", "unable to open", "no such file", "cannot open")):
                    raise
                import tempfile
                self.st, self.summary = load_live(tempfile.mkdtemp()), None          # no tables yet: show an empty state, say why
                self.db_error = "The database has no tables yet. Start the sink loader (python tools/run_sink.py), or run python tools/create_duckdb.py."
            self._c = {}
        else:
            self.st, self._c, self.summary = load_live(self.dir), {}, None

    def invalidate(self, raw_changed: bool = False):
        self._c = {}

    def _v(self):
        if "v" not in self._c:
            self._c["v"] = live_bronze(self.st, self.registry, self.coerce_rules)
        return self._c["v"]

    bronze = property(lambda s: s._v()[0])
    quarantine = property(lambda s: s._v()[1])
    warnings = property(lambda s: s._v()[2])
    raw = property(lambda s: s.st["warehouse"].sort_values("landed_at").drop_duplicates("event_id"))

    @property
    def drift(self):
        from .schema import drift_report
        if "d" not in self._c:
            self._c["d"] = drift_report(self)
        return self._c["d"]


def live_report(ls: LiveStore, now=None, grace_s: int = 60, window_s: int = 1800, target: float = 0.30,
                quotas: dict | None = None, purpose: str = "marketing_email") -> dict:
    rec = reconcile(ls.st, now, grace_s, quotas)
    now = rec["summary"]["now"]
    man = ls.st["manifest"].drop_duplicates("event_id")
    kpi = offer_conversion(ls.bronze, man, rec, ls.quarantine, target)
    rel = release_status(ls.bronze, man, ls.st, rec, ls.quarantine, now, window_s, purpose)
    loy = loyalty_integrity(ls.bronze, now, grace_s)
    return dict(rec=rec, kpi=kpi, release=rel, loyalty=loy, drift=ls.drift, quarantine=ls.quarantine)


def gateway_get(base: str, path: str, timeout: float = 3.0, token: str | None = None):
    try:
        req = urllib.request.Request(base.rstrip("/") + path, headers={"X-Admin-Token": token} if token else {})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read())
    except Exception:
        return None


def gateway_post(base: str, path: str, doc: dict | None = None, timeout: float = 5.0, token: str | None = None):
    req = urllib.request.Request(base.rstrip("/") + path, data=json.dumps(doc or {}).encode(), method="POST",
                                 headers={"Content-Type": "application/json", **({"X-Admin-Token": token} if token else {})})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read())
    except Exception as e:
        return dict(error=str(e))


def sync_from_gateway(base: str, dest, token: str | None = None, timeout: float = 20.0) -> dict:
    """Copy the gateway's stage logs over HTTP so the control tower can run on a different machine from the gateway."""
    from pathlib import Path
    dest = Path(dest)
    dest.mkdir(parents=True, exist_ok=True)
    sizes = {}
    for name in ("manifest", "attempts", "kafka", "warehouse", "consent"):
        req = urllib.request.Request(f"{base.rstrip('/')}/admin/export?name={name}", headers={"X-Admin-Token": token} if token else {})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            data = r.read()
        (dest / f"{name}.jsonl").write_bytes(data)
        sizes[name] = data.count(b"\n")
    return sizes
