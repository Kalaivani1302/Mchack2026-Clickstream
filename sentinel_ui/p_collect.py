"""1 · Collect & Verify: every expected event, by ID, at every hop."""
from __future__ import annotations

import pandas as pd
import streamlit as st

from sentinel import actions
from .common import approve_now, callout, chart, header, kpi, md, pill, queue, show, tone_of


def render(ctx):
    snap = ctx.snap
    header("1 · Collect & Verify", "Expected vs landed, by source, event type and stage: and exactly where it was lost")
    if snap.empty:
        callout("No data yet.", "grey")
        return
    rec = snap.report["rec"]
    s = rec["summary"]
    c = st.columns(6)
    for col, (label, key, tone) in zip(c, [("Expected", "expected", ""), ("Landed", "landed", "green"), ("Missing", "missing", "red"), ("Delayed", "delayed", "amber"),
                                           ("Pending", "pending", "amber"), ("Duplicates", "duplicated", "amber")]):
        col.markdown(kpi(label, f"{s[key]:,}", "", tone if s[key] else ""), unsafe_allow_html=True)
    st.markdown("#### Where events are lost")
    led = rec["ledger"]
    by_src = led.groupby("source")[["expected", "gateway", "kafka", "landed"]].sum()
    by_src.columns = ["1 Source said it sent", "2 Gateway accepted", "3 Kafka", "4 Warehouse"]
    chart(by_src)
    with st.expander("The full ledger: by source and event type"):
        show(led)

    st.markdown("#### Incidents")
    if not rec["incidents"]:
        callout("No incidents: every expected event reached the warehouse.", "green")
    for k, i in enumerate(rec["incidents"]):
        with st.expander(f"{i['incident_id']} · {i['source']} · {i['cause']} · {i['events']:,} events ({i['loss_pct']}%)", expanded=k == 0):
            md(f'{pill(i["severity"])} lost at <b>{i["stage"]}</b> &nbsp; {i["window_start"]} → {i["window_end"]}')
            st.write(f"**Why it matters:** {i['consequence']}")
            if i.get("reporting_value_at_risk"):
                st.write(f"**Reporting value at risk:** ${i['reporting_value_at_risk']:,.0f} (an estimate from trusted amounts, not proven lost revenue)")
            cc = st.columns([2, 2])
            cc[0].write("**Evidence**")
            cc[0].json({k2: v for k2, v in i["evidence"].items()})
            cc[1].write("**Affected downstream**")
            cc[1].json(i["affected"])
            st.write(f"**Recommended action:** {i['action']}")
            p = actions.proposal_for_incident(i)
            if p:
                b = st.columns([2, 2, 3])
                if b[0].button("Queue for approval", key=f"q_{i['incident_id']}"):
                    queue(ctx, **p)
                if b[1].button("Approve and apply now", key=f"a_{i['incident_id']}", disabled=not ctx.gateway):
                    approve_now(ctx, **p)
                if not ctx.gateway:
                    b[2].caption("Connect the gateway (sidebar) to apply this directly.")
            if st.button("Ask the Investigator", key=f"ask_{i['incident_id']}"):
                ctx.go("Copilot", copilot_prefill=f"Explain incident {i['incident_id']} and what to do")
    st.markdown("#### Missing events")
    ev = rec["events"]
    miss = ev[ev.state == "missing"]
    f = st.columns(3)
    src = f[0].selectbox("Source", ["all"] + sorted(miss.source.unique().tolist()), key="miss_src")
    cause = f[1].selectbox("Cause", ["all"] + sorted(miss.cause.dropna().unique().tolist()), key="miss_cause")
    view = miss if src == "all" else miss[miss.source == src]
    view = view if cause == "all" else view[view.cause == cause]
    f[2].markdown(kpi("Shown", f"{len(view):,}", "missing events"), unsafe_allow_html=True)
    cols = [c for c in ["event_id", "source", "event_type", "ts", "stage_lost", "cause", "channel", "amount", "currency"] if c in view.columns]
    show(view[cols].head(500), height=300)
    st.download_button("Download missing event ids (CSV)", view[cols].to_csv(index=False), "missing_events.csv", "text/csv", key="dl_missing")
