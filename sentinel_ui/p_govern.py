"""3 · Govern & Protect: personal data, consent and region rules, "may I use this?", and data-subject requests."""
from __future__ import annotations

import json

import pandas as pd
import streamlit as st

from sentinel import livegov
from sentinel.audit import subject_hash
from sentinel.governance import PURPOSES
from .common import approve_now, callout, chart, header, kpi, md, pill, show, tone_of


def render(ctx):
    snap = ctx.snap
    header("3 · Govern & Protect", "Find personal data, apply consent and region rules, answer “may I use this?”, honour data-subject requests")
    if snap.empty:
        callout("No data yet.", "grey")
        return
    t1, t2, t3, t4 = st.tabs(["PII & data protection", "Consent & region rules", "May I use this?", "Data-subject requests"])
    with t1:
        pii = snap.pii
        f = pii["findings"]
        leaks = pii["leak_events"]
        c = st.columns(3)
        c[0].markdown(kpi("Personal-data fields", f"{len(f)}", "tagged by name or by value", "amber" if len(f) else "green"), unsafe_allow_html=True)
        c[1].markdown(kpi("Events leaking personal data", f"{sum(leaks.values()):,}", "in free text that should hold none", "red" if leaks else "green"), unsafe_allow_html=True)
        c[2].markdown(kpi("Sources affected", f"{len(leaks)}", ", ".join(leaks) or "none", "red" if leaks else "green"), unsafe_allow_html=True)
        if leaks:
            callout(f"<b>Personal data is leaking into free text from {', '.join(leaks)}.</b> Redact it at the gateway and tell the source owner. "
                    "Until then, raw events must not be used for marketing.", "red")
        show(f.drop(columns=[c for c in ["event_ids"] if c in f.columns]))
        st.caption("Tagged two ways: by column name (a field called device_id is an identifier) and by value pattern (an email or phone number hiding in a note). Examples are masked.")
    with t2:
        st.markdown("#### Who may receive what, by region")
        show(snap.policy)
        cust = snap.customers
        tab = cust.groupby(["region", "consent_marketing_email"]).size().unstack(fill_value=0)
        st.markdown("#### Marketing-email consent by region")
        chart(tab)
        st.caption("Consent is effective-dated: a withdrawal after a grant wins, and a missing record is never treated as consent where opt-in applies (Canada).")
    with t3:
        c = st.columns(3)
        ds = c[0].selectbox("Dataset", ["gold", "bronze", "raw"], key="mu_ds", help="gold = the audience layer, raw = as landed")
        pu = c[1].selectbox("Purpose", list(PURPOSES), key="mu_pu")
        rg = c[2].selectbox("Region", ["US", "CA"], key="mu_rg")
        r = livegov.may_i_use(snap, ds, pu, rg)
        if "error" in r:
            callout(r["error"], "red")
        else:
            tone = tone_of(r["decision"])
            md(f'<div class="card {tone}"><h4>{pill(r["decision"])} &nbsp; {pu.replace("_", " ")} on {ds} in {rg}</h4>'
               f'{"<br>".join(r["reasons"])}</div>')
            k = st.columns(3)
            k[0].markdown(kpi("Customers in region", f"{r['region_customers']:,}", ""), unsafe_allow_html=True)
            k[1].markdown(kpi("May receive", f"{r['eligible_customers']:,}", f"{r['eligible_pct']}% have a valid basis", tone), unsafe_allow_html=True)
            k[2].markdown(kpi("Rules applied", ", ".join(r["rule_ids"]), ""), unsafe_allow_html=True)
            if r["excluded_by_status"]:
                st.write("**Excluded, by consent status:** " + ", ".join(f"{k_}: {v:,}" for k_, v in r["excluded_by_status"].items()))
            for cnd in r["conditions"]:
                callout(cnd, "amber")
        st.caption("The policy matrix is illustrative, not legal advice. Replace it with your counsel's rules in sentinel/governance.py.")
    with t4:
        uid = st.text_input("Customer id", key="dsar_uid", placeholder="e.g. c00042").strip()
        known = set(snap.customers.user_id)
        if uid:
            loc = livegov.dsar_locate(ctx.wh, uid)
            if loc["already_erased"]:
                callout(f"This subject (ref {subject_hash(uid)}) was already erased; the loader will not land them again.", "grey")
            elif not loc["total"]:
                callout("No data is held for this id.", "amber")
            else:
                st.write(f"**Data held** (subject ref `{subject_hash(uid)}`)")
                show(pd.DataFrame([dict(where=k, records=v) for k, v in loc["found"].items() if v]))
                a, e = st.columns(2)
                with a:
                    st.markdown("##### Access request")
                    if st.button("Build the export", key="dsar_access"):
                        st.session_state["dsar_export"] = livegov.dsar_access(ctx.wh, uid, ctx.actor)["export"]
                        st.rerun()
                    if st.session_state.get("dsar_export", {}).get("user_id") == uid:
                        exp = st.session_state["dsar_export"]
                        st.success(f"Export ready: {len(exp['events'])} events and {len(exp['consent'])} consent records. The request is audited.")
                        st.download_button("Download JSON", json.dumps(exp, indent=2, default=str), f"dsar_{subject_hash(uid)}.json", "application/json", key="dsar_dl")
                with e:
                    st.markdown("##### Erasure request")
                    reason = st.text_input("Request reference", key="dsar_reason", placeholder="e.g. privacy ticket #4411")
                    sure = st.checkbox("I understand erasure is permanent", key="dsar_sure")
                    typed = st.text_input("Type the customer id to confirm", key="dsar_typed")
                    if st.button("Erase this person", key="dsar_erase", disabled=not (sure and typed == uid and reason)):
                        approve_now(ctx, "dsar_delete", f"Erase data subject {subject_hash(uid)}", dict(user_id=uid, reason=reason), f"erasure request: {reason}")
        else:
            st.caption("Enter a customer id to see where their data is held, export it, or erase it. Every step is audited with the subject stored only as a hash.")
        n_sup = len(ctx.wh.table_rows("suppressed_subjects"))
        st.caption(f"{n_sup} erased subject(s) are suppressed: they are never loaded or exported again.")
