"""4 · Discover & Act: sessions, funnels, behaviour segments, and audiences released only when it is safe."""
from __future__ import annotations

import pandas as pd
import streamlit as st

from sentinel import livediscover
from .common import approve_now, callout, chart, header, kpi, md, pill, queue, show, tone_of


def render(ctx):
    snap = ctx.snap
    header("4 · Discover & Act", "Build sessions and funnels, cluster behaviour into segments, and release audiences that are safe to use")
    if snap.empty or snap.events.empty:
        callout("No validated customer events yet.", "grey")
        return
    t1, t2, t3 = st.tabs(["Sessions & funnel", "Segments", "Audience builder"])
    with t1:
        ss = snap.sessions
        c = st.columns(5)
        for col, (l, v, s) in zip(c, [("Sessions", f"{ss['sessions']:,}", "30-minute gap rule"), ("Customers", f"{ss['customers']:,}", ""), ("Events / session", ss["events_per_session"], ""),
                                      ("Median length", f"{ss['median_minutes']} min", ""), ("Sessions with an order", f"{ss['with_order_pct']}%", "")]):
            col.markdown(kpi(l, v, s), unsafe_allow_html=True)
        f = snap.funnel_customers
        st.markdown("#### Campaign to purchase, by customer")
        chart(f.set_index("step")[["count"]])
        show(f)
        st.markdown("#### In-app journey, by session")
        show(snap.funnel_sessions)
        inv = snap.distortion
        st.markdown("#### How loss distorts this funnel")
        show(inv)
        bad = inv[inv.invisible > 0].sort_values("invisible_pct", ascending=False)
        if len(bad):
            r = bad.iloc[0]
            callout(f"<b>{r.step}</b>: {int(r.invisible):,} events ({r.invisible_pct}%) are invisible because they were lost or quarantined, so every rate that uses this step is understated.", "amber")
    with t2:
        seg = snap.segment_summary
        st.markdown("#### Behaviour segments")
        st.caption("KMeans on recency, orders, spend, engagement and activations; each cluster is named from its profile.")
        show(seg)
        chart(seg.set_index("segment")[["avg_spend_usd"]])
        try:
            st.scatter_chart(snap.segments, x="recency_days", y="spend_usd", color="segment")
        except Exception:
            pass
        who = st.selectbox("Who is in a segment?", seg.segment.tolist(), key="seg_pick")
        show(snap.segments[snap.segments.segment == who].drop(columns=[c for c in ["cluster"] if c in snap.segments.columns]).head(200), height=260)
    with t3:
        c = st.columns(3)
        labels = {k: v["label"] for k, v in livediscover.RECIPES.items()}
        recipe = c[0].selectbox("Audience", list(labels), format_func=lambda k: labels[k], key="au_recipe")
        purpose = c[1].selectbox("Purpose", ["marketing_email", "analytics", "ad_targeting"], key="au_purpose")
        region = c[2].selectbox("Region", ["ALL", "US", "CA"], key="au_region")
        st.caption(f"**Rule:** {livediscover.RECIPES[recipe]['rule']}. **Use:** {livediscover.RECIPES[recipe]['why']}.")
        override = st.text_input("Override reason (optional: bypasses the data-quality and trust gates only, never consent or erasure)", key="au_override")
        r = livediscover.preview_audience(snap, recipe, purpose, region, override or None)
        tone = tone_of(r["status"])
        md(f'<div class="card {tone}"><h4>{pill(r["status"])}</h4>{r["message"]}</div>')
        k = st.columns(4)
        k[0].markdown(kpi("Match the rule", f"{r['requested']:,}", ""), unsafe_allow_html=True)
        k[1].markdown(kpi("May be released", f"{r['eligible']:,}", "consent + region rules", tone), unsafe_allow_html=True)
        k[2].markdown(kpi("Excluded (erased)", f"{r['suppressed_erased']:,}", ""), unsafe_allow_html=True)
        k[3].markdown(kpi("Rules applied", ", ".join(r["rule_ids"]), ""), unsafe_allow_html=True)
        g = r["trust_gate"]
        st.markdown("**Gates, in order**")
        rows = []
        if r["data_quality"]:
            rows.append(dict(gate="Data quality", result=r["data_quality"]["status"], detail=r["data_quality"]["headline"]))
        rows.append(dict(gate=f"Trust ≥ {g['threshold']:.0f}", result="PASS" if g["passed"] else "BLOCKED", detail=", ".join(f"{s} {v}" for s, v in g["contributing_sources"].items())))
        rows.append(dict(gate="Consent by region rule", result="APPLIED", detail=f"{sum(x['customers'] for x in r['excluded']):,} excluded for consent"))
        rows.append(dict(gate="Erasure requests", result="APPLIED", detail=f"{r['suppressed_erased']} erased subject(s) removed"))
        show(pd.DataFrame(rows))
        if r["excluded"]:
            st.write("**Excluded for consent**")
            show(pd.DataFrame(r["excluded"]))
        params = dict(recipe=recipe, purpose=purpose, region=region, **({"override_reason": override} if override else {}))
        b = st.columns([2, 2, 3])
        if b[0].button("Queue release for approval", key="au_queue", disabled=r["status"] != "READY"):
            queue(ctx, "export_audience", f"Release {r['audience']}", params, f"{r['eligible']:,} customers eligible; {r['message']}")
        if b[1].button("Approve and release now", key="au_now", disabled=r["status"] != "READY"):
            approve_now(ctx, "export_audience", f"Release {r['audience']}", params, f"{r['eligible']:,} customers eligible")
        last = st.session_state.get("last_export")
        if last:
            b[2].download_button(f"Download {last[0]} (CSV)", last[1], f"{last[0]}.csv", "text/csv", key="au_dl")
        ex = ctx.wh.table_rows("audience_exports")
        if ex:
            st.markdown("#### Released audiences")
            df = pd.DataFrame(ex)
            show(df.groupby(["export_id", "ts", "audience", "purpose", "region"]).size().rename("customers").reset_index().sort_values("ts", ascending=False))
