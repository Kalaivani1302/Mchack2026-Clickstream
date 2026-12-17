"""Actions & Audit: the approval queue, the alerts, and the trail of everything that was decided."""
from __future__ import annotations

import json

import pandas as pd
import streamlit as st

from sentinel import actions, monitor
from sentinel.audit import read_audit
from .common import after_decision, callout, header, kpi, md, pill, show, tone_of

NEEDS_GATEWAY = {"raise_quota", "reconsume"}


def render(ctx):
    header("Actions & Audit", "Agents propose. A person approves. Everything is recorded.")
    pend = actions.list_actions(ctx.wh, "PROPOSED")
    alerts = monitor.list_alerts(ctx.wh)
    t1, t2, t3 = st.tabs([f"Approvals ({len(pend)})", f"Alerts ({sum(a['status'] == 'open' for a in alerts)})", "Audit trail"])
    with t1:
        if not pend:
            callout("Nothing is waiting for you.", "green")
        for a in pend:
            md(f'<div class="card amber"><h4>{a["title"]} &nbsp; {pill(a["kind"], "grey")}</h4><span class="small">{a["action_id"]} · proposed by {a["proposed_by"]} · {a["ts"]}</span>'
               f'<br>{a["rationale"] or ""}</div>')
            with st.expander("Parameters"):
                st.json(a["params"])
            note = st.text_input("Note (optional)", key=f"note_{a['action_id']}")
            b = st.columns([1, 1, 4])
            blocked = a["kind"] in NEEDS_GATEWAY and not ctx.gateway
            if b[0].button("Approve", key=f"ap_{a['action_id']}", disabled=blocked):
                res = actions.ActionExecutor(ctx.svc).decide(a["action_id"], True, ctx.actor, note)
                after_decision(ctx, a["kind"], res)
                st.rerun()
            if b[1].button("Reject", key=f"rj_{a['action_id']}"):
                res = actions.ActionExecutor(ctx.svc).decide(a["action_id"], False, ctx.actor, note)
                after_decision(ctx, a["kind"], res)
                st.rerun()
            if blocked:
                b[2].caption("Connect the gateway in the sidebar to apply this.")
        done = [a for a in actions.list_actions(ctx.wh) if a["status"] != "PROPOSED"]
        if done:
            st.markdown("#### Decided")
            show(pd.DataFrame([dict(action_id=a["action_id"], status=a["status"], title=a["title"], decided_by=a["decided_by"], decided_at=a["decided_at"],
                                    result=json.dumps({k: v for k, v in (a["result"] or {}).items() if k != "gateway"})[:160]) for a in done]))
    with t2:
        hook = st.text_input("Webhook for new alerts (Slack, Teams or any JSON endpoint)", value=st.session_state.get("webhook", ""), key="webhook_in")
        st.session_state["webhook"] = hook
        if st.button("Run the monitor now", key="act_monitor"):
            from sentinel.monitor import WebhookNotifier
            r = monitor.run_monitor(ctx.wh, ctx.snap, WebhookNotifier(hook) if hook else None, actor="monitor-agent")
            ctx.toast(True, f"{len(r['new'])} new, {len(r['resolved'])} resolved, {r['open']} open" + (f", {r['notified']} sent to the webhook" if hook else ""))
            st.rerun()
        live = [a for a in alerts if a["status"] != "resolved"]
        if not live:
            callout("No open alerts. Run the monitor to check.", "green")
        for a in live:
            md(f'<div class="card {tone_of(a["severity"])}"><b>{a["title"]}</b><br>{pill(a["severity"])} {pill(a["status"])} <span class="small">{a["kind"].lower()} · {a["ts"]}</span></div>')
            if a["status"] == "open" and st.button("Acknowledge", key=f"ack_{a['alert_id']}"):
                monitor.ack_alert(ctx.wh, a["alert_id"], ctx.actor)
                st.rerun()
        res = [a for a in alerts if a["status"] == "resolved"]
        if res:
            with st.expander(f"{len(res)} resolved"):
                show(pd.DataFrame([dict(ts=a["ts"], title=a["title"], kind=a["kind"]) for a in res]))
    with t3:
        rows = read_audit(ctx.wh, 400)
        if not rows:
            st.caption("No actions have been recorded yet.")
        else:
            df = pd.DataFrame([dict(time=r["action_ts"], action=r["action"], actor=r["actor"], subject=r["subject_hash"], detail=json.dumps(r["detail"], default=str)[:220]) for r in rows])
            show(df, height=420)
            st.download_button("Download audit trail (CSV)", df.to_csv(index=False), "audit_trail.csv", "text/csv", key="audit_dl")
        st.caption("Data subjects appear only as a hash. The audit never stores a name or an id.")
