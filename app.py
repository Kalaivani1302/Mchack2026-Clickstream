"""Sentinel control tower. Run:  streamlit run app.py
Every page reads the warehouse (DuckDB by default): the data the gateway -> Kafka -> loader pipeline produced, or the demo week."""
from __future__ import annotations

import os as _os

for _v in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):          # one math thread: avoids a start-up memory error on some Windows machines
    _os.environ.setdefault(_v, "1")

import importlib.util
import sys
from pathlib import Path

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sentinel import BUILD, __version__  # noqa: E402
from sentinel.live import gateway_get  # noqa: E402
from sentinel.service import Params, SentinelService  # noqa: E402
from sentinel.sink import DatabaseLocked  # noqa: E402
from sentinel.warehouse import DEFAULT_URL, Warehouse  # noqa: E402
from sentinel_ui import common as U  # noqa: E402
from sentinel_ui import p_actions, p_collect, p_command, p_copilot, p_discover, p_govern, p_heal, p_pipeline  # noqa: E402

st.set_page_config(page_title="Sentinel · Data Trust Copilot", page_icon="🛡️", layout="wide")
U.md(U.CSS)
PAGES = {"Command center": p_command, "1 · Collect & Verify": p_collect, "2 · Validate & Heal": p_heal, "3 · Govern & Protect": p_govern,
         "4 · Discover & Act": p_discover, "Copilot": p_copilot, "Actions & Audit": p_actions, "Pipeline & Sources": p_pipeline}
ALIAS = {"Collect & Verify": "1 · Collect & Verify", "Validate & Heal": "2 · Validate & Heal", "Govern & Protect": "3 · Govern & Protect", "Discover & Act": "4 · Discover & Act"}


def default_url() -> str:
    url = U.cfg("SENTINEL_DB_URL")
    if url:
        return url
    path = U.cfg("SENTINEL_DB")
    if path:
        return path
    return DEFAULT_URL if importlib.util.find_spec("duckdb") else "sqlite:" + str(Path(__file__).resolve().parent / "data" / "sentinel.db")


def sidebar():
    with st.sidebar:
        U.md(f'<p class="brand">Sentinel<span>.</span></p><p class="tag">Data Trust Copilot · v{__version__}</p>')
        target = st.session_state.pop("nav_target", None)
        if target:
            st.session_state["nav"] = ALIAS.get(target, target)
        page = st.radio("Navigate", list(PAGES), key="nav", label_visibility="collapsed")
        st.divider()
        who = st.text_input("Acting as", value=U.cfg("SENTINEL_USER", "analyst"), key="actor", help="Recorded on every approval and in the audit trail.")
        with st.expander("Warehouse", expanded=False):
            url = st.text_input("Warehouse URL", value=default_url(), key="wh_url", help="duckdb:path · sqlite:path · bigquery:project.dataset (stub)")
        with st.expander("Gateway"):
            gw_url = st.text_input("Gateway URL", value=U.cfg("SENTINEL_GATEWAY_URL", "http://127.0.0.1:8080"), key="gw_url")
            token = st.text_input("Admin token", value=U.cfg("SENTINEL_ADMIN_TOKEN") or U.cfg("ADMIN_TOKEN"), type="password", key="gw_tok") or None
        with st.expander("Settings"):
            target_ = st.number_input("Conversion target", value=0.30, min_value=0.0, max_value=1.0, step=0.05, key="s_target")
            window = st.number_input("Conversion window (min)", value=30, min_value=1, key="s_window")
            grace = st.number_input("Grace period (s)", value=60, min_value=1, key="s_grace")
            gate = st.number_input("Trust gate", value=70, min_value=0, max_value=100, key="s_gate")
            quota = st.number_input("Mobile quota (if the gateway is not connected)", value=58, min_value=1, key="s_quota")
            st.text_input("Anthropic API key (optional: Claude copilot)", type="password", key="anthropic_key")
        refresh = st.button("↻ Refresh data", key="refresh")
        return page, who or "analyst", url, gw_url, token, Params(grace_s=int(grace), window_s=int(window) * 60, target=float(target_), trust_gate=float(gate), quotas={"mobile_app": int(quota)}), refresh


def gateway_state(url: str, token, force: bool):
    key = ("gw", url)
    if force or key not in st.session_state:
        ok = bool(url) and gateway_get(url, "/healthz", timeout=1.0) is not None
        st.session_state[key] = ok
    return st.session_state[key]


def main():
    page, actor, url, gw_url, token, params, refresh = sidebar()
    try:
        wh = Warehouse(url)
    except NotImplementedError as e:
        U.callout(str(e), "amber")
        return
    gw_ok = gateway_state(gw_url, token, refresh)
    gateway = dict(url=gw_url, token=token) if gw_ok else None
    if gw_ok:
        stats = gateway_get(gw_url, "/v1/stats") or {}
        if isinstance(stats.get("quotas"), dict):
            params.quotas = dict(stats["quotas"])
    svc = SentinelService(wh, params, gateway, actor)
    key = (url, params.grace_s, params.window_s, params.target, params.trust_gate, tuple(sorted(params.quotas.items())))
    if refresh or st.session_state.get("snap") is None or st.session_state.get("snap_key") != key:
        try:
            with st.spinner("Reading the warehouse ..."):
                st.session_state["snap"], st.session_state["snap_key"] = svc.load(), key
        except DatabaseLocked as e:
            U.callout(f"The warehouse is busy ({e}). Press ↻ Refresh in a moment.", "amber")
            return
        except Exception as e:
            U.callout(f"Could not read the warehouse: {type(e).__name__}: {e}", "red")
            return
    with st.sidebar:
        d = wh.describe()
        U.md(f'<p class="small">{U.pill("connected" if gw_ok else "gateway offline", "green" if gw_ok else "grey")} &nbsp; {d["kind"]} warehouse<br>build {BUILD}</p>')
    flash = st.session_state.pop("flash", None)
    if flash:
        (st.success if flash[0] == "success" else st.error)(flash[1])
    ctx = U.Ctx(svc, st.session_state["snap"], actor, gateway)
    PAGES[page].render(ctx)


main()
