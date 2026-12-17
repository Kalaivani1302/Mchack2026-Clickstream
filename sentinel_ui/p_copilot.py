"""Copilot: ask in plain words. Three specialist agents answer from evidence and can only propose actions."""
from __future__ import annotations

import streamlit as st

from sentinel import agents, actions
from .common import callout, header, md, pill

QUICK = ["What happened?", "Is the offer conversion KPI safe to decide on?", "Can I use this for a Canada email campaign?", "Where is personal data leaking into free text?",
         "Show me the funnel and where we lose people", "Preview the lapsed buyers audience", "Give me the morning brief"]


def render(ctx):
    header("Copilot", "Investigator · Governance · Activation: grounded in evidence, able to propose, never able to approve")
    key = st.session_state.get("anthropic_key") or None
    orch = agents.Orchestrator(ctx.svc, ctx.snap, actor="copilot", api_key=key)
    md(f'<span class="small">Mode: {pill(orch.mode, "green" if orch.mode == "claude" else "grey")} &nbsp; '
       f'{"Claude with tool-calling" if orch.mode == "claude" else "offline and deterministic (add an Anthropic API key in the sidebar for Claude)"}. '
       f'Agents can read the warehouse and <b>queue</b> proposals; approving, exporting and erasing are yours.</span>')
    hist = st.session_state.setdefault("chat", [])
    asked = st.session_state.pop("copilot_prefill", None)
    q = st.columns(len(QUICK))
    for i, (col, text) in enumerate(zip(q, QUICK)):
        if col.button(text if len(text) < 26 else text[:24] + "…", key=f"qp_{i}", help=text):
            asked = text
    typed = st.chat_input("Ask about trust, losses, policy, funnels or audiences")
    asked = typed or asked
    if asked:
        hist.append(dict(role="user", content=asked))
        out = orch.ask(asked, [dict(role=m["role"], content=m["content"]) for m in hist[:-1]])
        hist.append(dict(role="assistant", content=out["answer"], meta=dict(agent=out["agent"], mode=out["mode"], evidence=out["evidence"], proposals=out["proposals"])))
    if not hist:
        callout("Try a question above. For example: <i>What happened?</i> The Investigator will explain the incidents with evidence and queue the fixes for your approval.", "grey")
    for m in hist:
        with st.chat_message(m["role"]):
            st.markdown(m["content"])
            meta = m.get("meta")
            if meta:
                st.caption(f"Answered by the {meta['agent']} agent · {meta['mode']} mode · {len(meta['evidence'])} evidence item(s)")
                if meta["evidence"]:
                    with st.expander("Evidence"):
                        for e in meta["evidence"]:
                            st.write(f"**{e['id']} · {e['tool']}** {e['args'] or ''}")
                            st.json(e["result"], expanded=False)
                if meta["proposals"]:
                    st.info(f"{len(meta['proposals'])} proposal(s) are waiting in **Actions & Audit**: " + ", ".join(meta["proposals"][:6]))
    if hist and st.button("Clear conversation", key="chat_clear"):
        st.session_state["chat"] = []
        st.rerun()
    pend = len(actions.list_actions(ctx.wh, "PROPOSED"))
    if pend and st.button(f"Review {pend} pending approval(s)", key="chat_review"):
        ctx.go("Actions & Audit")
