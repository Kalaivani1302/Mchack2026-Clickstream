"""2 · Validate & Heal: schema drift, quarantine, and repairs a person approves."""
from __future__ import annotations

import pandas as pd
import streamlit as st

from sentinel.schema import propose_fix, repair_preview
from .common import approve_now, callout, header, kpi, md, pill, queue, show, tone_of


def render(ctx):
    snap = ctx.snap
    header("2 · Validate & Heal", "Detect schema drift, classify it, trace the impact, and repair only what a person approves")
    if snap.empty:
        callout("No data yet.", "grey")
        return
    d, q = snap.report["drift"], snap.ls.quarantine
    c = st.columns(4)
    c[0].markdown(kpi("Drift findings", f"{len(d)}", "classified by kind", "amber" if len(d) else "green"), unsafe_allow_html=True)
    c[1].markdown(kpi("Quarantined events", f"{len(q):,}", "kept, never dropped", "red" if len(q) else "green"), unsafe_allow_html=True)
    c[2].markdown(kpi("Valid (Bronze)", f"{len(snap.ls.bronze):,}", "passed the contract"), unsafe_allow_html=True)
    fixes = ctx.wh.table_rows("schema_fixes") if True else []
    c[3].markdown(kpi("Repairs applied", f"{len(fixes)}", "remembered across restarts"), unsafe_allow_html=True)
    if d.empty:
        callout("No schema drift: every landed event matches its registered contract.", "green")
    else:
        st.markdown("#### Drift detected")
        show(d[[c for c in ["drift_id", "kind", "severity", "source", "event_type", "field", "app_version", "events", "pct_of_type", "first_seen", "last_seen"] if c in d.columns]])
        opts = d.drift_id.tolist()
        labels = {r.drift_id: f"{r.drift_id} · {r.kind} · {r.event_type}.{r.field} · {r.events} events" for r in d.itertuples()}
        pick = st.selectbox("Choose a finding", opts, format_func=lambda x: labels[x], key="heal_pick")
        fx = propose_fix(snap.ls, pick)
        if fx.get("error"):
            callout(fx["error"], "red")
            return
        md(f'<div class="card {tone_of("AMBER")}"><h4>Proposed repair {pill(fx["action"], "amber")}</h4>{fx["description"]}<br><span class="small">Risk: {fx.get("risk", "n/a")} · Owner: {fx.get("owner", "n/a")}</span></div>')
        imp = fx.get("downstream_impact") or {}
        ic = st.columns(3)
        for col, key in zip(ic, ("metrics", "dashboards", "audiences")):
            col.markdown(f"**Affected {key}**")
            col.write(", ".join(imp.get(key, [])) or "none")
        if fx.get("recoverable"):
            pv = repair_preview(snap.ls, fx)
            pc = st.columns(3)
            pc[0].markdown(kpi("Would recover", f"{pv['would_recover']:,}", "of the quarantined events", "green"), unsafe_allow_html=True)
            pc[1].markdown(kpi("Would remain", f"{pv['remaining']:,}", "still need a source fix"), unsafe_allow_html=True)
            pc[2].markdown(kpi("Quarantine total", f"{pv['total']:,}", ""), unsafe_allow_html=True)
            if pv["samples"]:
                st.write("**Before → after, on real events (nothing changed yet)**")
                show(pd.DataFrame([dict(event_id=x["event_id"], before=x["before"], after=x["after"], valid_after=x["valid_after"]) for x in pv["samples"]]))
            b = st.columns([2, 2, 3])
            if b[0].button("Queue for approval", key="heal_queue"):
                queue(ctx, "schema_fix", f"{fx['action']} {fx['event_type']}.{fx['field']}", dict(drift_id=pick), fx["description"])
            if b[1].button("Approve and apply", key="heal_apply"):
                approve_now(ctx, "schema_fix", f"{fx['action']} {fx['event_type']}.{fx['field']}", dict(drift_id=pick), fx["description"])
            b[2].caption("Applying replays the quarantined events and saves the repair, so it survives a restart.")
        else:
            callout("This drift cannot be repaired downstream: it needs a fix at the source. Escalate to the owning team.", "amber")
    if fixes:
        st.markdown("#### Repairs already approved")
        show(pd.DataFrame(fixes)[["fix_id", "ts", "event_type", "field", "action", "approved_by"]])
    with st.expander("Quarantined events (the originals are kept)"):
        if len(q):
            show(q[[c for c in ["event_id", "source", "event_type", "ts", "user_id", "reason_code", "field", "detail", "app_version"] if c in q.columns]].head(300), height=300)
        else:
            st.caption("The quarantine is empty.")
