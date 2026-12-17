"""Store: the shared state every module and the copilot read from."""
from __future__ import annotations

import pickle
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from . import config as C
from .schema import V1_SCHEMAS, SchemaRegistry, drift_report, run_validation

CACHE = Path(__file__).resolve().parent.parent / "data" / "store.pkl"


@dataclass
class Store:
    users: pd.DataFrame
    raw: pd.DataFrame
    emitted: pd.DataFrame
    gateway_log: pd.DataFrame
    kafka_produced: pd.DataFrame
    gateway_load: pd.DataFrame = None
    gateway_limits: dict = field(default_factory=dict)
    replay_buffers: dict = field(default_factory=dict)
    registry: SchemaRegistry = field(default_factory=lambda: SchemaRegistry(V1_SCHEMAS))
    coerce_rules: dict = field(default_factory=dict)
    audit: list = field(default_factory=list)
    exports: list = field(default_factory=list)
    suppressed: set = field(default_factory=set)
    replay_log: list = field(default_factory=list)
    _cache: dict = field(default_factory=dict, repr=False)

    # ---- construction ----
    @classmethod
    def build(cls, seed: int = C.SEED, n_users: int = C.N_USERS) -> "Store":
        from .generator import generate
        d = generate(seed, n_users)
        return cls(users=d["users"], raw=d["raw"], emitted=d["emitted"],
                   gateway_log=d["gateway_log"], kafka_produced=d["kafka_produced"],
                   gateway_load=d["gateway_load"], gateway_limits=d["gateway_limits"],
                   replay_buffers=d["replay_buffers"])

    @classmethod
    def load_or_build(cls, path: Path = CACHE, rebuild: bool = False) -> "Store":
        if path.exists() and not rebuild:
            with open(path, "rb") as f:
                return pickle.load(f)
        s = cls.build()
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "wb") as f:
            pickle.dump(s, f)
        return s

    # ---- memoised derived tables ----
    def _memo(self, key, fn):
        if key not in self._cache:
            self._cache[key] = fn()
        return self._cache[key]

    def invalidate(self, raw_changed: bool = False):
        keep = {} if raw_changed else {k: v for k, v in self._cache.items() if k == "pii"}
        self._cache = keep

    def _validation(self):
        return self._memo("validation", lambda: run_validation(self.raw, self.registry, self.coerce_rules))

    @property
    def bronze(self): return self._validation()[0]
    @property
    def quarantine(self): return self._validation()[1]
    @property
    def warnings(self): return self._validation()[2]

    @property
    def gold(self):
        from .discover import build_gold
        return self._memo("gold", lambda: build_gold(self.bronze))

    @property
    def drift(self): return self._memo("drift", lambda: drift_report(self))

    @property
    def ledger(self):
        from .loss import build_ledger
        return self._memo("ledger", lambda: build_ledger(self))

    @property
    def incidents(self):
        from .loss import detect_incidents
        return self._memo("incidents", lambda: detect_incidents(self))

    @property
    def pii(self):
        from .governance import scan_pii
        return self._memo("pii", lambda: scan_pii(self.raw))

    @property
    def capacity(self):
        from .loss import capacity_report
        return self._memo("capacity", lambda: capacity_report(self))

    @property
    def alerts(self):
        from .loss import proactive_alerts
        return self._memo("alerts", lambda: proactive_alerts(self))

    @property
    def trust(self):
        from .trust import compute_trust
        return self._memo("trust", lambda: compute_trust(self))
