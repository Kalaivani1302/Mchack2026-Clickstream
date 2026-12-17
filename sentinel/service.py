"""The service layer: one warehouse read becomes one Snapshot that every page, agent and report shares."""
from __future__ import annotations

from dataclasses import dataclass, field
from functools import cached_property

import pandas as pd

from . import config as C
from .live import LiveStore, live_report
from .livediscover import (STEPS_CUSTOMER, STEPS_SESSION, describe_segments, events_frame, funnel, funnel_distortion, segment_users, session_stats,
                           sessionize, user_features)
from .livefix import load_fixes
from .livegov import customers_frame, policy_matrix, scan_pii
from .livetrust import compute_live_trust
from .warehouse import Warehouse


@dataclass
class Params:
    grace_s: int = 60
    window_s: int = 1800
    target: float = 0.30
    purpose: str = "marketing_email"
    trust_gate: float = C.TRUST_GATE
    quotas: dict = field(default_factory=lambda: {"mobile_app": 58})


class Snapshot:
    """An immutable view of the warehouse at one moment. Heavy analyses are computed once, on first use."""

    def __init__(self, ls: LiveStore, params: Params, suppressed: set, error: str | None, now):
        self.ls, self.params, self.suppressed, self.error, self.now = ls, params, suppressed, error, now

    summary = property(lambda s: s.ls.summary)

    @cached_property
    def report(self) -> dict:
        return live_report(self.ls, now=self.now, grace_s=self.params.grace_s, window_s=self.params.window_s, target=self.params.target,
                           quotas=self.params.quotas, purpose=self.params.purpose)

    @cached_property
    def pii(self) -> dict:
        return scan_pii(self.ls)

    @cached_property
    def customers(self) -> pd.DataFrame:
        return customers_frame(self.ls, self.now)

    @cached_property
    def policy(self) -> pd.DataFrame:
        return policy_matrix(self.customers)

    @cached_property
    def trust(self) -> dict:
        return compute_live_trust(self.ls, self.report["rec"], self.pii, self.report["drift"])

    @cached_property
    def events(self) -> pd.DataFrame:
        return sessionize(events_frame(self.ls))

    @cached_property
    def sessions(self) -> dict:
        return session_stats(self.events)

    @cached_property
    def funnel_customers(self) -> pd.DataFrame:
        return funnel(self.events, STEPS_CUSTOMER, "user_id")

    @cached_property
    def funnel_sessions(self) -> pd.DataFrame:
        return funnel(self.events, STEPS_SESSION, "session_id")

    @cached_property
    def distortion(self) -> pd.DataFrame:
        return funnel_distortion(self.ls)

    @cached_property
    def features(self) -> pd.DataFrame:
        return user_features(self.events, self.now)

    @cached_property
    def segments(self) -> pd.DataFrame:
        return segment_users(self.features)

    @cached_property
    def segment_summary(self) -> pd.DataFrame:
        return describe_segments(self.segments)

    @property
    def empty(self) -> bool:
        return not len(self.ls.st["manifest"]) and not len(self.ls.st["warehouse"])


class SentinelService:
    def __init__(self, wh: Warehouse, params: Params | None = None, gateway: dict | None = None, actor: str = "analyst"):
        self.wh, self.params, self.gateway, self.actor = wh, params or Params(), gateway, actor

    def load(self, now=None) -> Snapshot:
        frames, summary, err = self.wh.frames()
        fixes, suppressed = [], set()
        try:
            with self.wh.session() as c:
                fixes = load_fixes(c)
                suppressed = {r[0] for r in c.execute("SELECT subject_hash FROM suppressed_subjects").fetchall()}
        except Exception:
            pass
        ls = LiveStore.from_frames(frames, summary, fixes)
        ls.db_error = err
        return Snapshot(ls, self.params, suppressed, err, pd.Timestamp(now) if now is not None else pd.Timestamp.now(tz="UTC").tz_localize(None))
