"""Sentinel's agents: an Orchestrator routes a question to one of three specialists, and a Monitor agent (monitor.py) watches in the background.

    Investigator   what happened, why, how bad, and what to do about it (loss, drift, trust, KPI)
    Governance     may I use this? where is personal data? a data-subject request
    Activation     funnels, segments, and audiences: who can be reached, and what is in the way

Rules that hold for every agent (and are tested):
  * They are READ-ONLY. Their tools inspect the warehouse. None approves, exports, erases or changes anything.
  * They may PROPOSE actions. A proposal only joins the approval queue; a person decides in Actions & Audit.
  * Every claim comes from a tool result, listed as numbered evidence the person can open.
Two modes with the same tools and the same answer shape: offline (deterministic, no API key) and Claude (tool-calling, ANTHROPIC_API_KEY).
"""
from __future__ import annotations

import os
import re

import pandas as pd

from . import actions, livediscover, livegov, monitor
from .audit import subject_hash
from .tools import compact, jsonable

MODEL = os.getenv("SENTINEL_MODEL", "claude-sonnet-5-5")
_S = lambda d: {"type": "string", "description": d}
SPEC = {
    "get_overview": ("Trust per source, record counts, the KPI verdict, the audience release status, open alerts and pending approvals.", {}, []),
    "get_incidents": ("Loss incidents found by reconciling every expected event by ID: where it stopped, the cause with evidence, business consequence, recommended action.",
                      {"source": _S("optional source filter")}, []),
    "get_kpi_decision": ("Is offer conversion safe to decide on? Reported value, the range the missing events allow, and the verdict.", {}, []),
    "get_drift": ("Schema drift classified by kind, the events quarantined, downstream impact, and the proposed repair for each (needs approval).", {}, []),
    "get_trust": ("Trust Score per source with its four components and open issues.", {"source": _S("optional source")}, []),
    "get_trust_history": ("The trust score over time per source.", {}, []),
    "get_alerts": ("Open and acknowledged alerts raised by the monitor.", {}, []),
    "scan_pii": ("Personal data tagged by field name and found by value pattern in free text, with masked examples and counts per source.", {}, []),
    "may_i_use": ("Policy decision for a dataset, purpose and region: ALLOW / ALLOW_CONSENTED_ONLY / DENY with rule ids and counts.",
                  {"dataset": _S("raw | bronze | gold"), "purpose": _S("analytics | marketing_email | ad_targeting"), "region": _S("US | CA")}, ["dataset", "purpose", "region"]),
    "locate_subject": ("Where one customer's data is held, as counts only (read-only; the export and the erasure are human actions).", {"user_id": _S("e.g. c00042")}, ["user_id"]),
    "get_funnel": ("The campaign-to-purchase funnel by customer and by session, and how much of each step is invisible because of loss.", {}, []),
    "get_segments": ("Behaviour segments (KMeans) with size, spend, engagement and recency.", {}, []),
    "preview_audience": ("Dry-run an audience: how many may be released, the consent exclusions, and which gate (data quality, trust, consent, erasure) stands in the way.",
                         {"recipe": _S("activated_no_purchase | engaged_not_activated | lapsed_buyers | loyal_buyers"), "purpose": _S("analytics | marketing_email | ad_targeting"),
                          "region": _S("US | CA | ALL")}, ["recipe"]),
    "list_pending_actions": ("Actions already waiting for a person's decision.", {}, []),
    "propose_action": ("QUEUE an action for human approval. It does not run it. kind: raise_quota{source,quota} | reconsume{} | schema_fix{drift_id} | "
                       "export_audience{recipe,purpose,region} | dsar_delete{user_id}.",
                       {"kind": _S("raise_quota | reconsume | schema_fix | export_audience | dsar_delete"), "title": _S("short title"),
                        "params": {"type": "object", "description": "parameters for the kind"}, "rationale": _S("why, with the evidence")}, ["kind", "title", "params", "rationale"]),
}
AGENTS = {
    "investigator": dict(label="Investigator", tools=["get_overview", "get_incidents", "get_kpi_decision", "get_drift", "get_trust", "get_trust_history", "get_alerts",
                                                      "list_pending_actions", "propose_action"],
                         system="You are Sentinel's Investigator. Explain what happened to the data, why, how much it matters to the business, and what to do. Lead with the answer, then the evidence."),
    "governance": dict(label="Governance", tools=["get_overview", "scan_pii", "may_i_use", "locate_subject", "get_alerts", "list_pending_actions", "propose_action"],
                       system="You are Sentinel's Governance agent. Answer 'may I use this?' with the decision and rule ids, find personal data, and handle data-subject requests. Policy is illustrative, not legal advice."),
    "activation": dict(label="Activation", tools=["get_overview", "get_funnel", "get_segments", "preview_audience", "get_trust", "list_pending_actions", "propose_action"],
                       system="You are Sentinel's Activation agent. Explain funnels, segments and audiences, and say exactly which gate stands in the way of releasing an audience."),
}
COMMON = ("Rules: ground every statement in tool results and cite them; never invent numbers or ids; you can only PROPOSE actions: approving, exporting and erasing are human decisions "
          "made in the Actions & Audit page; be concise (under about 200 words unless asked).")
FORBIDDEN_TOOLS = {"approve_action", "reject_action", "apply_fix", "export_audience", "dsar_delete", "run_dsar", "execute_action"}


def tool_specs(names: list[str]) -> list[dict]:
    return [dict(name=n, description=SPEC[n][0], input_schema=dict(type="object", properties=SPEC[n][1], required=SPEC[n][2])) for n in names]


class LiveTools:
    """The agents' only window into the warehouse. Read-only, except propose_action, which only adds to the approval queue."""

    def __init__(self, svc, snap, actor: str = "copilot"):
        self.svc, self.snap, self.actor = svc, snap, actor

    def get_overview(self) -> dict:
        s, rep = self.snap, self.snap.report
        return dict(trust={k: dict(score=v["score"], status=v["status"]) for k, v in s.trust.items()}, summary={k: v for k, v in rep["rec"]["summary"].items() if k != "now"},
                    kpi=dict(status=rep["kpi"]["status"], reported=rep["kpi"]["reported"], upper=float(rep["kpi"]["upper"]), target=rep["kpi"]["target"]),
                    audience_release=dict(status=rep["release"]["status"], headline=rep["release"]["headline"]),
                    open_alerts=len(monitor.list_alerts(self.svc.wh, "open")), pending_actions=len(actions.list_actions(self.svc.wh, "PROPOSED")),
                    customers=len(s.customers), warehouse=self.svc.wh.describe()["url"])

    def get_incidents(self, source: str | None = None) -> list:
        return [i for i in self.snap.report["rec"]["incidents"] if not source or i["source"] == source]

    def get_kpi_decision(self) -> dict:
        return dict(kpi=self.snap.report["kpi"], release=dict(status=self.snap.report["release"]["status"], headline=self.snap.report["release"]["headline"],
                                                              reasons=self.snap.report["release"]["reasons"], members=self.snap.report["release"]["members"],
                                                              proven_phantom=self.snap.report["release"]["proven_phantom"]))

    def get_drift(self) -> dict:
        from .schema import propose_fix
        d = self.snap.report["drift"]
        fixes = [propose_fix(self.snap.ls, x) for x in d.drift_id] if len(d) else []
        return dict(drift=d, proposed_fixes=fixes)

    def get_trust(self, source: str | None = None) -> dict:
        t = self.snap.trust
        return {source: t[source]} if source and source in t else t

    def get_trust_history(self) -> list:
        return monitor.trust_history(self.svc.wh)

    def get_alerts(self) -> list:
        return [a for a in monitor.list_alerts(self.svc.wh) if a["status"] != "resolved"]

    def scan_pii(self) -> dict:
        f = self.snap.pii["findings"]
        return dict(findings=f, leak_events=self.snap.pii["leak_events"])

    def may_i_use(self, dataset: str, purpose: str, region: str) -> dict:
        return livegov.may_i_use(self.snap, dataset, purpose, region)

    def locate_subject(self, user_id: str) -> dict:
        r = livegov.dsar_locate(self.svc.wh, user_id)
        return dict(user_ref=subject_hash(user_id), found=r["found"], total=r["total"], already_erased=r["already_erased"])

    def get_funnel(self) -> dict:
        return dict(by_customer=self.snap.funnel_customers, by_session=self.snap.funnel_sessions, invisible=self.snap.distortion, sessions=self.snap.sessions)

    def get_segments(self) -> dict:
        return dict(segments=self.snap.segment_summary)

    def preview_audience(self, recipe: str, purpose: str = "marketing_email", region: str = "ALL") -> dict:
        r = livediscover.preview_audience(self.snap, recipe, purpose, region)
        r.pop("eligible_users", None)
        return r

    def list_pending_actions(self) -> list:
        return [dict(action_id=a["action_id"], kind=a["kind"], title=a["title"], proposed_by=a["proposed_by"]) for a in actions.list_actions(self.svc.wh, "PROPOSED")]

    def propose_action(self, kind: str, title: str, params: dict, rationale: str) -> dict:
        if kind not in actions.KINDS:
            return dict(error=f"unknown kind '{kind}'. Use one of {actions.KINDS}")
        if kind == "dsar_delete" and params.get("user_id"):
            title = f"Erase data subject {subject_hash(params['user_id'])}"                       # the proposal title never carries the identifier
        aid = actions.propose(self.svc.wh, kind, title, params, rationale, self.actor)
        return dict(action_id=aid, status="PROPOSED", note="Queued. A person must approve it in Actions & Audit; nothing has been changed.")


def run_tool(tools: LiveTools, allowed: list[str], name: str, args: dict) -> dict:
    if name in FORBIDDEN_TOOLS or name not in allowed:
        return dict(error=f"tool '{name}' is not available to this agent")
    try:
        return jsonable(getattr(tools, name)(**(args or {})))
    except Exception as e:
        return dict(error=f"{type(e).__name__}: {e}")


_REGION = {"canada": "CA", "canadian": "CA", "ca": "CA", "us": "US", "usa": "US", "america": "US", "united states": "US"}
_UID = re.compile(r"\bc\d{5}\b", re.I)


class Orchestrator:
    def __init__(self, svc, snap=None, actor: str = "copilot", model: str | None = None, api_key: str | None = None):
        self.svc, self.snap, self.actor = svc, snap or svc.load(), actor
        self.tools, self.model = LiveTools(svc, self.snap, actor), model or MODEL
        key, self.client = api_key or os.getenv("ANTHROPIC_API_KEY"), None
        if key:
            try:
                import anthropic
                self.client = anthropic.Anthropic(api_key=key)
            except ImportError:
                self.client = None

    mode = property(lambda s: "claude" if s.client else "offline")

    # ---- routing -----------------------------------------------------------------------------------------------------------------------
    @staticmethod
    def route(q: str) -> str:
        ql = q.lower()
        if _UID.search(ql) or re.search(r"may i|can i use|allowed|permitted|consent|opt.?(in|out)|\bpii\b|personal data|privacy|dsar|erase|erasure|gdpr|ccpa|subject request|region rule|policy", ql):
            return "governance"
        if re.search(r"funnel|session|segment|cluster|audience|lapsed|loyal|engag|win.?back|nudge|release|activate|campaign perform|who (can|should) (i|we)", ql):
            return "activation"
        return "investigator"

    def ask(self, question: str, history: list[dict] | None = None) -> dict:
        agent = self.route(question)
        if re.search(r"\b(brief|summary|overview|status|morning)\b", question.lower()) and not _UID.search(question):
            return self.brief()
        if self.client:
            try:
                return self._ask_claude(agent, question, history or [])
            except Exception as e:
                out = self._offline(agent, question)
                out["answer"] = f"_(Claude API unavailable: {type(e).__name__}; answered in offline mode.)_\n\n" + out["answer"]
                return out
        return self._offline(agent, question)

    # ---- Claude mode ---------------------------------------------------------------------------------------------------------------
    def _ask_claude(self, agent: str, question: str, history: list[dict]) -> dict:
        cfg = AGENTS[agent]
        msgs = [{"role": h["role"], "content": h["content"]} for h in history[-6:]] + [{"role": "user", "content": question}]
        ev, proposals = [], []
        for _ in range(7):
            resp = self.client.messages.create(model=self.model, max_tokens=1500, system=cfg["system"] + "\n" + COMMON, tools=tool_specs(cfg["tools"]), messages=msgs)
            if resp.stop_reason != "tool_use":
                text = "".join(b.text for b in resp.content if b.type == "text")
                return dict(answer=text, evidence=ev, agent=cfg["label"], proposals=proposals, mode="claude")
            msgs.append({"role": "assistant", "content": resp.content})
            results = []
            for b in resp.content:
                if b.type == "tool_use":
                    out = run_tool(self.tools, cfg["tools"], b.name, dict(b.input))
                    ev.append(dict(id=f"E{len(ev) + 1}", tool=b.name, args=dict(b.input), result=out))
                    if b.name == "propose_action" and out.get("action_id"):
                        proposals.append(out["action_id"])
                    results.append(dict(type="tool_result", tool_use_id=b.id, content=compact(out)))
            msgs.append({"role": "user", "content": results})
        return dict(answer="I could not finish within the tool-call budget; see the evidence gathered.", evidence=ev, agent=cfg["label"], proposals=proposals, mode="claude")

    # ---- offline mode (deterministic) -----------------------------------------------------------------------------------------------
    def _call(self, ev: list, agent: str, name: str, **args) -> dict:
        out = run_tool(self.tools, AGENTS[agent]["tools"], name, args)
        ev.append(dict(id=f"E{len(ev) + 1}", tool=name, args=args, result=out))
        return out

    def _offline(self, agent: str, q: str, ev: list | None = None) -> dict:
        ev, props = ev if ev is not None else [], []
        ans = getattr(self, "_" + agent)(q, ev, props)
        return dict(answer=ans, evidence=ev, agent=AGENTS[agent]["label"], proposals=props, mode="offline")

    def _propose(self, ev, props, agent, **kw):
        out = self._call(ev, agent, "propose_action", **kw)
        if out.get("action_id") and out["action_id"] not in props:
            props.append(out["action_id"])
        return out

    # -- Investigator --
    def _investigator(self, q: str, ev: list, props: list) -> str:
        a, ql = "investigator", q.lower()
        ov = self._call(ev, a, "get_overview")
        e_ov = len(ev)
        src = {k: v for k, v in ov["trust"].items() if k != "overall"}
        if not src:
            return "There is no data in the warehouse yet. Start the sink loader, send events, or load the demo week."
        worst = min(src, key=lambda k: src[k]["score"])
        L = [f"**Overall trust is {ov['trust']['overall']['status']} ({ov['trust']['overall']['score']}/100). Weakest source: `{worst}` ({src[worst]['score']}, {src[worst]['status']}).** [E{e_ov}]"]
        if re.search(r"kpi|conversion|safe to (decide|act)", ql):
            k = self._call(ev, a, "get_kpi_decision")
            kp, rl = k["kpi"], k["release"]
            L += ["", f"**KPI verdict: {kp['status']}.** Reported conversion is {kp['reported']:.1%}; with the missing events it could be as high as {kp['upper']:.1%} "
                      f"(target {kp['target']:.0%}). [E{len(ev)}]", f"- {kp['message']}", f"- Audience release: **{rl['status']}**. {rl['headline']}"]
            return "\n".join(L)
        inc = sorted(self._call(ev, a, "get_incidents"), key=lambda i: -i["events"]) if not isinstance(ov, str) else []
        e_inc = len(ev)
        L += ["", "**What happened**"]
        for i in inc[:5]:
            extra = ""
            evd = i["evidence"]
            if i["cause_code"] == "RATE_LIMIT":
                extra = f" Quota {evd.get('configured_quota')}/min against a peak of {evd.get('peak_demand_per_min')}/min; recommended {evd.get('recommended_quota')}/min."
            what = f"{i['events']:,} duplicate rows" if i["cause_code"] == "DUPLICATE_DELIVERY" else f"{i['events']:,} events lost"
            L.append(f"- **{i['incident_id']}** `{i['source']}` at {i['stage']}: {what} ({i['loss_pct']}%). Cause: {i['cause']}.{extra} [E{e_inc}]")
        if not inc:
            L.append("- No missing events: everything expected has landed.")
        dr = self._call(ev, a, "get_drift")
        e_dr = len(ev)
        for r in (dr["drift"][:4] if len(dr["drift"]) else []):
            L.append(f"- **{r['drift_id']}** schema drift `{r['kind']}` on `{r['event_type']}.{r['field']}` ({r['source']}): {r['events']:,} events quarantined. [E{e_dr}]")
        val = sum(i.get("reporting_value_at_risk") or 0 for i in inc)
        if val:
            L += ["", f"**Business impact:** about ${val:,.0f} of reporting value is invisible (an estimate of exposure from trusted amounts, not proven lost revenue). [E{e_inc}]"]
        ph = []
        for i in inc:
            if i["cause_code"] == "RATE_LIMIT" and i["evidence"].get("recommended_quota"):
                ph.append(self._propose(ev, props, a, kind="raise_quota", title=f"Raise the {i['source']} quota to {i['evidence']['recommended_quota']}/min",
                                        params=dict(source=i["source"], quota=int(i["evidence"]["recommended_quota"])),
                                        rationale=f"{i['incident_id']}: {i['events']} events rejected (HTTP 429); peak demand {i['evidence'].get('peak_demand_per_min')}/min"))
        if any(i["cause_code"] == "SINK_DROP" for i in inc):
            ph.append(self._propose(ev, props, a, kind="reconsume", title="Re-read the offsets that never landed", params={}, rationale="Sink drop: the events are still in Kafka"))
        for f in dr["proposed_fixes"]:
            if f.get("recoverable"):
                ph.append(self._propose(ev, props, a, kind="schema_fix", title=f"{f['action']} {f['event_type']}.{f['field']}", params=dict(drift_id=f["drift_id"]),
                                        rationale=f["description"]))
        if props:
            L += ["", f"**I queued {len(props)} proposal(s) for your approval** in Actions & Audit (nothing has been changed): " + "; ".join(
                  f"{p}" for p in props[:6]) + (" …" if len(props) > 6 else "")]
        L.append("\nUntil these are approved, audiences built on the affected sources stay blocked by the trust gate.")
        return "\n".join(L)

    # -- Governance --
    def _governance(self, q: str, ev: list, props: list) -> str:
        a, ql = "governance", q.lower()
        uid = _UID.search(q)
        if uid:
            u = uid.group().lower()
            loc = self._call(ev, a, "locate_subject", user_id=u)
            f = ", ".join(f"{k}: {v}" for k, v in loc["found"].items() if v) or "nothing"
            if re.search(r"delet|eras|forget|remove", ql):
                p = self._propose(ev, props, a, kind="dsar_delete", title="erase", params=dict(user_id=u), rationale="data-subject erasure request")
                return (f"**I cannot erase data myself: erasure is irreversible, so a person has to approve it.** I located the subject (ref `{loc['user_ref']}`): {f}. [E1]\n"
                        f"I queued erasure request **{p.get('action_id')}** in Actions & Audit. On approval the person is removed from every table, a hash is kept so the loader never lands them again, "
                        "and the audit records who approved it.")
            return (f"**Data held for subject ref `{loc['user_ref']}`** [E1]: {f}. {'Already erased.' if loc['already_erased'] else ''}\n"
                    "The full export (access request) is a human action in Govern & Protect, and it is audited.")
        if re.search(r"pii|personal data|privacy|free.?text|identif", ql):
            p = self._call(ev, a, "scan_pii")
            rows = p["findings"]
            L = ["**Personal data found in the warehouse** [E1]"]
            for r in rows[:6]:
                L.append(f"- `{r['source']}` `{r['event_type']}.{r['field']}`: {r['pii_type']} via {r['method']} ({r['category']}), {r['hits']:,} hits, e.g. `{r['example_masked']}`")
            leaks = ", ".join(f"{s}: {n}" for s, n in p["leak_events"].items()) or "none"
            L += ["", f"**Leaks into free text (events per source):** {leaks}.", "Recommended: redact at the gateway and tell the source owner; free text must not carry identifiers."]
            return "\n".join(L)
        region = next((v for k, v in _REGION.items() if re.search(rf"\b{k}\b", ql)), None)
        purpose = "marketing_email" if re.search(r"email|campaign|marketing|newsletter|offer", ql) else "ad_targeting" if re.search(r"\bads?\b|advertis|targeting", ql) else "analytics"
        dataset = next((d for d in ("raw", "bronze") if re.search(rf"\b{d}\b", ql)), "gold")
        if not region:
            return "Which region is this for, US or Canada? The rules differ: opt-out in the US, opt-in for Canadian marketing."
        r = self._call(ev, a, "may_i_use", dataset=dataset, purpose=purpose, region=region)
        if "error" in r:
            return r["error"]
        head = {"ALLOW": "Yes.", "ALLOW_CONSENTED_ONLY": "Only for customers with a valid basis.", "DENY": "No."}[r["decision"]]
        L = [f"**{head}** `{r['decision']}` for **{purpose}** on **{dataset}** in **{region}**. [E1]", ""] + [f"- {x}" for x in r["reasons"]]
        L.append(f"- Eligible: **{r['eligible_customers']:,} of {r['region_customers']:,}** customers ({r['eligible_pct']}%). Excluded by status: {r['excluded_by_status']}.")
        L += [f"- Condition: {c}" for c in r["conditions"]]
        return "\n".join(L + ["", "_Illustrative policy matrix, not legal advice._"])

    # -- Activation --
    def _activation(self, q: str, ev: list, props: list) -> str:
        a, ql = "activation", q.lower()
        recipe = ("activated_no_purchase" if re.search(r"activated|win.?back|no purchase", ql) else "lapsed_buyers" if re.search(r"lapsed", ql) else
                  "loyal_buyers" if re.search(r"loyal|best customers", ql) else "engaged_not_activated" if re.search(r"engag|nudge|never activated", ql) else None)
        if recipe is None and re.search(r"segment|cluster", ql):
            s = self._call(ev, a, "get_segments")["segments"]
            L = ["**Behaviour segments (KMeans on recency, orders, spend, engagement, activations)** [E1]"]
            L += [f"- **{r['segment']}**: {r['customers']:,} customers, ${r['avg_spend_usd']:.2f} average spend, {r['avg_orders']:.2f} orders, {r['avg_recency_days']:.1f} days since last activity" for r in s]
            return "\n".join(L)
        if recipe is None:
            f = self._call(ev, a, "get_funnel")
            c = f["by_customer"]
            drops = [(r, c[i - 1]) for i, r in enumerate(c) if i and r["drop_off"] is not None]
            worst = max(drops, key=lambda t: t[1]["count"] - t[0]["count"]) if drops else None
            L = ["**Campaign-to-purchase funnel, by customer** [E1]"] + [f"- {r['step']}: {r['count']:,} ({r['pct_of_start']}% of start)" for r in c]
            if worst:
                L.append(f"\nBiggest drop: **{worst[1]['step']} -> {worst[0]['step']}** ({worst[1]['count'] - worst[0]['count']:,} customers).")
            inv = f["invisible"]
            bad = [r for r in inv if r["invisible"] > 0]
            if bad:
                L.append("**Loss distorts this funnel:** " + "; ".join(f"{r['step']} has {r['invisible']:,} events invisible ({r['invisible_pct']}%)" for r in bad[:3]) + ".")
            return "\n".join(L)
        region = next((v for k, v in _REGION.items() if re.search(rf"\b{k}\b", ql)), "ALL")
        purpose = "analytics" if "analytics" in ql else "marketing_email"
        r = self._call(ev, a, "preview_audience", recipe=recipe, purpose=purpose, region=region)
        g = r["trust_gate"]
        L = [f"**Audience: {r['audience']}** ({r['rule']}) [E1]", f"- {r['requested']:,} customers match; **{r['eligible']:,}** may be released for {purpose} in {region}; {r['suppressed_erased']} excluded as erased.",
             f"- Rules applied: {', '.join(r['rule_ids'])}."]
        if r["status"] in ("BLOCKED_BY_TRUST_GATE", "BLOCKED_BY_DATA_QUALITY"):
            L.append(f"- **Release is BLOCKED** ({r['status']}): {r['message']}")
            if r["data_quality"]:
                L.append(f"- Why: {'; '.join(r['data_quality']['reasons'][:2])}")
            L.append("Approve the proposed fixes first, or a person can record a documented override (consent is never overridden).")
        elif r["status"] == "NO_ELIGIBLE_CUSTOMERS":
            L.append("- No customer here may receive this purpose in this region.")
        else:
            L.append(f"- Trust gate passed ({g['contributing_sources']}). The release is a human decision.")
            if re.search(r"export|release|send|activate|queue", ql):
                p = self._propose(ev, props, a, kind="export_audience", title=f"Release {r['audience']}", params=dict(recipe=recipe, purpose=purpose, region=region),
                                  rationale=f"{r['eligible']:,} customers eligible; all gates passed")
                L.append(f"- I queued release request **{p.get('action_id')}** for approval.")
        return "\n".join(L)

    # -- the daily brief --
    def brief(self) -> dict:
        ev, props = [], []
        parts = [self._offline("investigator", "what happened", ev)["answer"]]
        parts.append("\n---\n**Governance:** " + self._offline("governance", "pii personal data", ev)["answer"].split("\n", 1)[-1].strip()[:600])
        parts.append("\n---\n**Activation:** " + self._offline("activation", "activated audience win-back", ev)["answer"])
        props = [a["action_id"] for a in actions.list_actions(self.svc.wh, "PROPOSED")]
        return dict(answer="\n".join(parts), evidence=ev, agent="Orchestrator", proposals=props, mode="offline")
