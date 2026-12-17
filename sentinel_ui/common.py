"""Shared look and helpers for the Sentinel control tower."""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd
import streamlit as st

from sentinel.tools import jsonable

ROOT = Path(__file__).resolve().parent.parent
GOLD, RED, CHAR = "#FBB912", "#D81E26", "#1D1D1B"
TONE = {"GREEN": "green", "READY": "green", "SAFE_PASS": "green", "ALLOW": "green", "ok": "green", "open": "red", "APPROVED": "green", "COMPLETED_EXPORT": "green",
        "AMBER": "amber", "WARNING": "amber", "ALLOW_CONSENTED_ONLY": "amber", "INSUFFICIENT_EVIDENCE": "amber", "MEDIUM": "amber", "PROPOSED": "amber", "acknowledged": "amber",
        "RED": "red", "BLOCKED": "red", "SAFE_FAIL": "red", "NOT_SAFE_TO_DECIDE": "red", "DENY": "red", "HIGH": "red", "FAILED": "red", "REJECTED": "grey", "resolved": "green",
        "BLOCKED_BY_TRUST_GATE": "red", "BLOCKED_BY_DATA_QUALITY": "red", "NO_ELIGIBLE_CUSTOMERS": "amber", "EXPORTED": "green", "LOW": "grey"}

CSS = f"""
<style>
.block-container {{ padding-top: 1.4rem; max-width: 1400px; }}
h1, h2, h3 {{ letter-spacing: -0.01em; }}
[data-testid="stSidebar"] {{ background: {CHAR}; }}
[data-testid="stSidebar"] * {{ color: #F4F4F2; }}
[data-testid="stSidebar"] input, [data-testid="stSidebar"] textarea {{ color: {CHAR} !important; }}
.brand {{ font-size: 1.55rem; font-weight: 800; letter-spacing: -0.02em; margin: 0; }}
.brand span {{ color: {GOLD}; }}
.tag {{ color: #B9B9B4; font-size: .82rem; margin: -2px 0 14px 0; }}
.hdr {{ display:flex; align-items:center; justify-content:space-between; border-bottom: 3px solid {GOLD}; padding-bottom: 8px; margin-bottom: 18px; }}
.hdr h2 {{ margin:0; font-size:1.5rem; }}
.hdr .sub {{ color:#6b6b6b; font-size:.9rem; }}
.card {{ background:#fff; border:1px solid #E6E6E1; border-radius:14px; padding:16px 18px; margin-bottom:12px; box-shadow:0 1px 2px rgba(0,0,0,.04); }}
.card h4 {{ margin:0 0 6px 0; font-size:1rem; }}
.card.red {{ border-left:6px solid {RED}; }} .card.amber {{ border-left:6px solid {GOLD}; }} .card.green {{ border-left:6px solid #1E9E5A; }} .card.grey {{ border-left:6px solid #BDBDB8; }}
.kpi {{ background:#fff; border:1px solid #E6E6E1; border-radius:14px; padding:14px 16px; height:100%; }}
.kpi .l {{ font-size:.78rem; color:#6b6b6b; text-transform:uppercase; letter-spacing:.04em; }}
.kpi .v {{ font-size:1.9rem; font-weight:800; line-height:1.15; }}
.kpi .s {{ font-size:.82rem; color:#6b6b6b; }}
.kpi.red .v {{ color:{RED}; }} .kpi.green .v {{ color:#1E9E5A; }} .kpi.amber .v {{ color:#B7791F; }}
.pill {{ display:inline-block; padding:2px 10px; border-radius:999px; font-size:.74rem; font-weight:700; letter-spacing:.02em; }}
.pill.green {{ background:#E6F6EE; color:#157347; }} .pill.amber {{ background:#FFF1CC; color:#8A5A00; }} .pill.red {{ background:#FDE8E9; color:#B3202A; }} .pill.grey {{ background:#ECECE8; color:#555; }}
.ring {{ --p:0; --c:{GOLD}; width:132px; height:132px; border-radius:50%; background:conic-gradient(var(--c) calc(var(--p)*1%), #ECECE8 0); display:flex; align-items:center; justify-content:center; margin:auto; }}
.ring > div {{ width:100px; height:100px; border-radius:50%; background:#fff; display:flex; flex-direction:column; align-items:center; justify-content:center; }}
.ring b {{ font-size:2rem; line-height:1; }} .ring small {{ color:#6b6b6b; font-size:.7rem; }}
.bar {{ height:7px; background:#ECECE8; border-radius:99px; overflow:hidden; margin:2px 0 7px 0; }} .bar > i {{ display:block; height:100%; border-radius:99px; }}
.bl {{ display:flex; justify-content:space-between; font-size:.78rem; color:#555; }}
.callout {{ padding:12px 16px; border-radius:10px; margin:8px 0 14px 0; font-size:.95rem; }}
.callout.red {{ background:#FDE8E9; border-left:5px solid {RED}; }} .callout.amber {{ background:#FFF6DA; border-left:5px solid {GOLD}; }}
.callout.green {{ background:#E6F6EE; border-left:5px solid #1E9E5A; }} .callout.grey {{ background:#F0F0EC; border-left:5px solid #BDBDB8; }}
.small {{ color:#6b6b6b; font-size:.84rem; }}
</style>
"""


def md(html: str):
    st.markdown(html, unsafe_allow_html=True)


def tone_of(status: str) -> str:
    return TONE.get(str(status), "grey")


def pill(text: str, tone: str | None = None) -> str:
    return f'<span class="pill {tone or tone_of(text)}">{str(text).replace("_", " ")}</span>'


def kpi(label: str, value, sub: str = "", tone: str = "") -> str:
    return f'<div class="kpi {tone}"><div class="l">{label}</div><div class="v">{value}</div><div class="s">{sub}</div></div>'


def callout(text: str, tone: str = "grey"):
    md(f'<div class="callout {tone}">{text}</div>')


def ring(score: float, status: str, label: str = "trust") -> str:
    col = {"GREEN": "#1E9E5A", "AMBER": GOLD, "RED": RED}.get(status, "#BDBDB8")
    return f'<div class="ring" style="--p:{max(0, min(100, score))};--c:{col}"><div><b>{score:.0f}</b><small>{label}</small></div></div>'


def bars(components: dict) -> str:
    out = []
    for k, v in components.items():
        col = "#1E9E5A" if v >= 85 else GOLD if v >= 70 else RED
        out.append(f'<div class="bl"><span>{k}</span><span>{v:.0f}</span></div><div class="bar"><i style="width:{v}%;background:{col}"></i></div>')
    return "".join(out)


def header(title: str, sub: str = ""):
    md(f'<div class="hdr"><h2>{title}</h2><div class="sub">{sub}</div></div>')


def safe(df: pd.DataFrame) -> pd.DataFrame:
    d = df.copy()
    for c in d.columns:
        if d[c].map(lambda v: isinstance(v, (dict, list, tuple, set, frozenset))).any():
            d[c] = d[c].map(lambda v: json.dumps(jsonable(v)) if isinstance(v, (dict, list, tuple, set, frozenset)) else v)
    return d


def show(df: pd.DataFrame, height: int | None = None):
    if df is None or not len(df):
        st.caption("Nothing to show.")
        return
    kw = dict(hide_index=True)
    if height:
        kw["height"] = height
    st.dataframe(safe(df), **kw)


def chart(df: pd.DataFrame, kind: str = "bar", **kw):
    try:
        (st.line_chart if kind == "line" else st.bar_chart)(df, **kw)
    except Exception:
        show(df.reset_index() if df.index.name else df)


def cfg(name: str, default: str = "") -> str:
    v = os.getenv(name)
    if v:
        return v
    try:
        v = st.secrets[name]
        return v if isinstance(v, str) else default
    except Exception:
        return default


@dataclass
class Ctx:
    """What every page needs: the warehouse service, the current snapshot, who is acting, and how to reach the gateway."""
    svc: object
    snap: object
    actor: str
    gateway: dict | None = None
    notes: list = field(default_factory=list)

    @property
    def wh(self):
        return self.svc.wh

    def invalidate(self):
        st.session_state["snap"] = None

    def go(self, page: str, **state):
        st.session_state["nav_target"] = page
        st.session_state.update(state)
        st.rerun()

    def toast(self, ok: bool, msg: str):
        st.session_state["flash"] = ("success" if ok else "error", msg)


def queue(ctx: Ctx, kind: str, title: str, params: dict, rationale: str):
    from sentinel import actions
    aid = actions.propose(ctx.wh, kind, title, params, rationale, f"ui:{ctx.actor}")
    ctx.toast(True, f"Queued {aid} for approval (Actions & Audit). Nothing has been changed yet.")
    st.rerun()


def after_decision(ctx: Ctx, kind: str, res: dict):
    """Bookkeeping after any approval: tell the person, drop the stale snapshot, and keep a download of a released audience."""
    ctx.toast(res["ok"], res["message"])
    if res["ok"] and kind == "export_audience":
        eid = res["result"]["export_id"]
        rows = ctx.wh.table_rows("audience_exports", "WHERE export_id = ?", (eid,))
        st.session_state["last_export"] = (eid, pd.DataFrame(rows)[["user_id", "region", "purpose", "audience"]].to_csv(index=False))
    ctx.invalidate()


def approve_now(ctx: Ctx, kind: str, title: str, params: dict, rationale: str):
    """A person pressing 'Approve and apply' is the approval: it is still proposed, decided and audited like any other action."""
    from sentinel import actions
    aid = actions.propose(ctx.wh, kind, title, params, rationale, f"ui:{ctx.actor}")
    res = actions.ActionExecutor(ctx.svc).decide(aid, True, ctx.actor)
    after_decision(ctx, kind, res)
    st.rerun()
