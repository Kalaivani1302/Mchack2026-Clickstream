"""Command center: is my data safe to act on, right now?"""
from __future__ import annotations

import pandas as pd
import streamlit as st

from sentinel import actions, monitor
from .common import bars, callout, chart, header, kpi, md, pill, ring, tone_of


def render(ctx):
    snap = ctx.snap
    header("Command center", "Is the data behind your decisions complete, correct and safe to use?")
    if snap.error:
        callout(snap.error, "amber")
    if snap.empty:
        callout("<b>No data in the warehouse yet.</b> Open <b>Pipeline &amp; Sources</b> to send events through the gateway, or load the demo week.", "grey")
        if st.button("Open Pipeline & Sources", key="cc_empty_go"):
            ctx.go("Pipeline & Sources")
        return
    rep, s, t = snap.report, snap.report["rec"]["summary"], snap.trust
    kp, rel, ov = rep["kpi"], rep["release"], t["overall"]
    open_alerts, pending = monitor.list_alerts(ctx.wh, "open"), actions.list_actions(ctx.wh, "PROPOSED")
    top = st.columns([1.15, 1, 1, 1.25, 1.15, 1.1])
    with top[0]:
        md(f'<div class="card" style="text-align:center">{ring(ov["score"], ov["status"], "overall trust")}<div style="margin-top:8px">{pill(ov["status"])}</div>'
           f'<div class="small">activation gate {snap.params.trust_gate:.0f}</div></div>')
    miss_pct = 100 * s["missing"] / max(s["expected"], 1)
    top[1].markdown(kpi("Landed / expected", f"{s['landed']:,}", f"of {s['expected']:,} expected events", "green" if not s["missing"] else ""), unsafe_allow_html=True)
    top[2].markdown(kpi("Missing events", f"{s['missing']:,}", f"{miss_pct:.1f}% never arrived · {s['duplicated']:,} duplicates", "red" if s["missing"] else "green"), unsafe_allow_html=True)
    top[3].markdown(kpi("Offer conversion", f"{kp['reported']:.1%}", f"could be {kp['reported']:.0%}–{kp['upper']:.0%} · target {kp['target']:.0%}<br>{pill(kp['status'])}", tone_of(kp["status"])), unsafe_allow_html=True)
    top[4].markdown(kpi("Audience release", pill(rel["status"]), f"{rel['members']:,} members · {rel['eligible']:,} consented", ""), unsafe_allow_html=True)
    top[5].markdown(kpi("Awaiting you", f"{len(pending)}", f"approvals · {len(open_alerts)} open alerts", "amber" if pending else "green"), unsafe_allow_html=True)

    st.markdown("#### Trust by source")
    srcs = [k for k in t if k != "overall"]
    cols = st.columns(max(len(srcs), 1))
    for c, k in zip(cols, srcs):
        v = t[k]
        issue = f'<div class="small" style="margin-top:6px">{v["open_issues"][0][:110]}</div>' if v["open_issues"] else '<div class="small" style="margin-top:6px">No open issues.</div>'
        c.markdown(f'<div class="card {tone_of(v["status"])}"><h4>{k} {pill(v["status"])}</h4><div style="font-size:1.7rem;font-weight:800">{v["score"]:.1f}</div>{bars(v["components"])}{issue}</div>', unsafe_allow_html=True)

    left, right = st.columns([3, 2])
    with left:
        st.markdown("#### Trust over time")
        hist = monitor.trust_history(ctx.wh)
        if hist:
            df = pd.DataFrame(hist)
            df["ts"] = pd.to_datetime(df.ts)
            chart(df.pivot_table(index="ts", columns="source", values="score", aggfunc="last"), "line")
        else:
            st.caption("No history yet. Each monitor run records one point per source.")
        b = st.columns(3)
        if b[0].button("● Record a snapshot now", key="cc_monitor", help="The monitor agent: records trust, raises alerts for new problems, resolves cleared ones."):
            from sentinel.monitor import WebhookNotifier
            hook = st.session_state.get("webhook") or None
            r = monitor.run_monitor(ctx.wh, snap, WebhookNotifier(hook) if hook else None, actor=f"monitor-agent")
            ctx.toast(True, f"Monitor run: {len(r['new'])} new alerts, {len(r['resolved'])} resolved, {r['open']} open.")
            st.rerun()
        if b[1].button("Morning brief", key="cc_brief"):
            ctx.go("Copilot", copilot_prefill="Give me the morning brief")
        if b[2].button("Review approvals", key="cc_appr"):
            ctx.go("Actions & Audit")
    with right:
        st.markdown("#### Needs attention")
        items = sorted(monitor.derive_alerts(snap), key=lambda a: {"HIGH": 0, "MEDIUM": 1, "LOW": 2}.get(a["severity"], 3))
        if not items:
            callout("Nothing needs attention. Everything expected has landed and is valid.", "green")
        for a in items[:6]:
            md(f'<div class="card {tone_of(a["severity"])}" style="padding:10px 14px"><b>{a["title"]}</b><br>{pill(a["severity"])} <span class="small">{a["kind"].lower()}</span></div>')
        if st.button("Ask the copilot what to do", key="cc_ask"):
            ctx.go("Copilot", copilot_prefill="What happened and what should I fix?")
