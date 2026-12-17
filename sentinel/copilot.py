"""AI copilot: Claude with tool-calling over Sentinel APIs, plus a deterministic offline mode.

Both modes call the SAME tools and return the same shape, so the demo works with no API key and
no network. Every claim is backed by an evidence entry (tool + arguments + result).
"""
from __future__ import annotations

import os
import re

import pandas as pd

from .tools import TOOL_SPECS, compact, run_tool

MODEL = os.getenv("SENTINEL_MODEL", "claude-sonnet-5-5")

SYSTEM = """You are Sentinel Copilot, the AI layer of a data-trust control tower for event/clickstream pipelines.
Rules:
1. Ground every statement in tool results. Never invent numbers, rule IDs or incident IDs. If data is missing, say so.
2. Lead with the answer, then evidence (cite incident/drift/rule IDs like INC-002, D-001, POL-CA-EML-001), then the recommended action.
3. You may PROPOSE fixes but never claim to have applied them: approvals, audience exports and erasures are human actions in the UI.
4. For any 'may I use this' question call may_i_use and quote the decision and rule IDs. If a trust gate would block activation, say so.
5. Translate technical loss into business terms (events invisible, orders missing, reporting value at risk) when relevant. Never call missing events 'lost revenue': say 'reporting value at risk'.
6. Be concise (under ~200 words unless asked). Policy answers are illustrative, not legal advice."""

_REG = {"canada": "CA", "canadian": "CA", "ca": "CA", "us": "US", "usa": "US", "america": "US", "united states": "US"}


def _win(i: dict) -> str:
    s, e = pd.Timestamp(i["start"]), pd.Timestamp(i["end"])
    if s.date() == e.date():
        return f"{s:%a %d %b %H:%M}-{e:%H:%M}"
    return f"{s:%a %d %b %H:%M} to {e:%a %d %b %H:%M}"


class Copilot:
    def __init__(self, store, model: str | None = None, api_key: str | None = None):
        self.store, self.model = store, model or MODEL
        key = api_key or os.getenv("ANTHROPIC_API_KEY")
        self.client = None
        if key:
            try:
                import anthropic
                self.client = anthropic.Anthropic(api_key=key)
            except ImportError:
                self.client = None

    @property
    def mode(self) -> str:
        return "claude" if self.client else "offline"

    def ask(self, question: str, history: list[dict] | None = None) -> dict:
        if self.client:
            try:
                return self._ask_claude(question, history or [])
            except Exception as e:  # network/auth/etc. -> degrade gracefully
                out = self._ask_offline(question)
                out["answer"] = f"_(Claude API unavailable: {type(e).__name__}; answered in offline mode.)_\n\n" + out["answer"]
                return out
        return self._ask_offline(question)

    # ---------------- Claude mode ----------------
    def _ask_claude(self, question: str, history: list[dict]) -> dict:
        msgs = [{"role": h["role"], "content": h["content"]} for h in history[-6:]] + [{"role": "user", "content": question}]
        evidence: list[dict] = []
        for _ in range(6):
            resp = self.client.messages.create(model=self.model, max_tokens=1500, system=SYSTEM,
                                               tools=TOOL_SPECS, messages=msgs)
            if resp.stop_reason != "tool_use":
                text = "".join(b.text for b in resp.content if b.type == "text")
                return dict(answer=text, evidence=evidence, mode="claude")
            msgs.append({"role": "assistant", "content": resp.content})
            results = []
            for b in resp.content:
                if b.type == "tool_use":
                    out = run_tool(self.store, b.name, dict(b.input))
                    evidence.append(dict(id=f"E{len(evidence) + 1}", tool=b.name, args=dict(b.input), result=out))
                    results.append(dict(type="tool_result", tool_use_id=b.id, content=compact(out)))
            msgs.append({"role": "user", "content": results})
        return dict(answer="I could not finish within the tool-call budget; see the evidence gathered.",
                    evidence=evidence, mode="claude")

    # ---------------- Offline mode ----------------
    def _call(self, ev: list, tool: str, **args) -> dict:
        out = run_tool(self.store, tool, args)
        ev.append(dict(id=f"E{len(ev) + 1}", tool=tool, args=args, result=out))
        return out

    def _ask_offline(self, q: str) -> dict:
        ql, ev = q.lower(), []
        uid = re.search(r"\bu\d{5}\b", ql)
        if uid and re.search(r"delet|eras|forget", ql):
            ans = ("Erasure is irreversible, so I can't run it from chat. Use **Govern -> DSAR -> Delete** where a human "
                   f"confirms it and the audit record is written. I can run an *access* request for `{uid.group()}` if you want.")
        elif uid or "dsar" in ql:
            ans = self._dsar(ev, uid.group() if uid else None)
        elif re.search(r"may i|can i|allowed|permitted|consent|campaign|use (this|the)", ql):
            ans = self._policy(ev, ql)
        elif re.search(r"funnel|conversion|drop.?off", ql):
            ans = self._funnel(ev)
        elif re.search(r"segment|audience|lapsed|breakfast|high.?value|abandon", ql):
            ans = self._audience(ev, ql)
        elif re.search(r"quota|rate.?limit|capacity|headroom|throttl|429", ql):
            ans = self._capacity(ev)
        elif re.search(r"drift|schema|type change|cart_value|quarantin|fix", ql):
            ans = self._drift(ev)
        else:
            ans = self._incident(ev)
        return dict(answer=ans, evidence=ev, mode="offline")

    def _incident(self, ev) -> str:
        tr = self._call(ev, "get_trust_scores")
        lr = self._call(ev, "get_loss_report")
        dr = self._call(ev, "get_drift_report")
        cp = self._call(ev, "get_capacity_report")
        srcs = {k: v for k, v in tr.items() if k != "overall"}
        worst = min(srcs, key=lambda k: srcs[k]["score"])
        ov = tr["overall"]
        lines = [f"**Overall trust is {ov['status']} ({ov['score']}/100). Weakest source: `{worst}` "
                 f"({srcs[worst]['score']}, {srcs[worst]['status']}).** [E1]", "", "**What happened**"]
        for i in sorted(lr["incidents"], key=lambda x: -x["lost"])[:5]:
            lines.append(f"- **{i['incident_id']}** `{i['source']}` {i['transition'].replace('->', ' -> ')}, {_win(i)}: "
                         f"{i['lost']:,} events lost ({i['loss_pct']}%). Cause: {i['cause']} "
                         f"(confidence {i['confidence']}). [E2]")
        for d in dr["drift"]:
            if d["severity"] == "error":
                lines.append(f"- **{d['drift_id']}** schema drift `{d['kind']}` on `{d['event_type']}.{d['field']}` "
                             f"({d['source']}): {d['events']:,} events quarantined ({d['pct_of_type']}% of type). [E3]")
        rl = next((i for i in lr["incidents"] if i["cause_code"] == "RATE_LIMIT"), None)
        if rl:
            e, c = rl["evidence"], next((r for r in cp["capacity"] if r["source"] == rl["source"]), None)
            lead = f" The same quota was already above 80% on {pd.Timestamp(c['first_warning']):%a %d %b %H:%M}, {int(c['warning_lead_hours'])}h before the first rejection, so this was predictable." if c and c["warning_lead_hours"] else ""
            lines += ["", f"**Why the rate limit hit:** the API gateway quota for `{rl['source']}` is {e['configured_limit_per_min']} req/min but demand peaked at "
                          f"{e['peak_demand_per_min']} req/min ({e['peak_vs_limit_pct']}% of quota), so every request over the limit was rejected with HTTP 429.{lead} [E2][E4]"]
        b = lr["business_impact"]
        lines += ["", f"**Business impact:** {b['missing_events']:,} events ({b['missing_pct']}%) never reached Raw and "
                      f"{b['quarantined']:,} more are quarantined. About {b['missing_orders']:,} orders are missing, roughly "
                      f"${b['est_revenue_at_risk_usd']:,.0f} of order value (estimated reporting value at risk, not proven lost revenue) is invisible to dashboards. [E2]"]
        reach = lambda i: sum(len(i["impact"][k]) for k in ("tables", "dashboards", "audiences", "models"))
        top = max(lr["incidents"], key=reach) if lr["incidents"] else None
        if top:
            lines += ["", f"**Downstream impact ({top['incident_id']}):** tables {top['impact']['tables']}, dashboards "
                          f"{top['impact']['dashboards']}, audiences {top['impact']['audiences']}. [E2]"]
        lf = [f for f in lr["proposed_fixes"] if f.get("recoverable")]
        sf = [f for f in dr["proposed_fixes"] if f.get("recoverable")]
        if lf or sf:
            lines += ["", "**Proposed fixes (a human approves each one):**"]
            lines += [f"- {f['fix_id']}: {f['description']} [E2]" for f in lf]
            lines += [f"- {f['fix_id']}: {f['action']} on `{f['event_type']}.{f['field']}` [E3]" for f in sf]
        esc = [i for i in lr["incidents"] if i["cause_code"] == "PAYLOAD_TOO_LARGE"]
        if esc:
            lines.append(f"- Not replayable: `{esc[0]['source']}` payloads over the {64}KB cap need a source-side fix ({esc[0]['incident_id']}); escalate to the {esc[0]['source']} team. [E2]")
        lines.append("Until approved, audience exports from RED sources stay blocked by the trust gate.")
        return "\n".join(lines)

    def _capacity(self, ev) -> str:
        cp = self._call(ev, "get_capacity_report")
        lines = ["**API gateway quota headroom** [E1]"]
        for r in cp["capacity"]:
            rec = (f"recommended quota {r['recommended_limit_per_min']}/min" if r["peak_saturation_pct"] > 80
                   else "headroom is healthy, no change needed")
            lines.append(f"- `{r['source']}`: limit {r['limit_per_min']}/min, peak demand {r['peak_demand_per_min']}/min "
                         f"({r['peak_saturation_pct']}% of quota), {rec}.")
        for a in cp["alerts"]:
            if a["type"] == "CAPACITY":
                lines.append(f"- **Alert:** {a['message']}")
        lines.append("\nAfter you approve the quota increase and replay in Collect & Verify, headroom is restored to the recommended 25%.")
        return "\n".join(lines)

    def _drift(self, ev) -> str:
        dr = self._call(ev, "get_drift_report")
        lines = ["**Schema drift detected** [E1]"]
        for d in dr["drift"]:
            lines.append(f"- {d['drift_id']} `{d['kind']}` {d['event_type']}.{d['field']} (source {d['source']}, "
                         f"app {d['app_version']}): {d['events']:,} events ({d['pct_of_type']}%).")
        fld = next((d["field"] for d in dr["drift"] if d["kind"] == "TYPE_CHANGE"), None)
        if fld:
            im = self._call(ev, "trace_impact", kind="field", name=fld)["impact"]
            lines += ["", f"**Blast radius of `{fld}`:** tables {im['tables']}; dashboards {im['dashboards']}. [E2]"]
        lines += ["", "**Proposed fixes** (human approval required):"]
        for f in dr["proposed_fixes"]:
            lines.append(f"- {f['fix_id']}: {f['description']} Risk: {f['risk']}.")
        return "\n".join(lines)

    def _policy(self, ev, ql) -> str:
        region = next((v for k, v in _REG.items() if re.search(rf"\b{k}\b", ql)), None)
        purpose = ("marketing_email" if re.search(r"email|campaign|marketing|newsletter", ql)
                   else "ad_targeting" if re.search(r"\bads?\b|advertis|targeting", ql) else "analytics")
        dataset = next((d for d in ("raw", "bronze") if d in ql), "gold")
        if not region:
            return "Which region is this for, US or Canada? The rules differ (opt-out in the US, opt-in for Canadian marketing)."
        r = self._call(ev, "may_i_use", dataset=dataset, purpose=purpose, region=region)
        head = {"ALLOW": "Yes.", "ALLOW_CONSENTED_ONLY": "Only for consented users.", "DENY": "No."}[r["decision"]]
        lines = [f"**{head}** `{r['decision']}` for **{purpose}** on **{dataset}** in **{region}**. [E1]", ""]
        lines += [f"- {x}" for x in r["reasons"]]
        lines.append(f"- Eligible: **{r['eligible_users']:,} of {r['region_users']:,}** users ({r['eligible_pct']}%). Excluded: {r['excluded_by_status']}.")
        lines += [f"- Condition: {c}" for c in r["conditions"]]
        lines.append("\n_Illustrative policy matrix, not legal advice._")
        return "\n".join(lines)

    def _dsar(self, ev, uid) -> str:
        if not uid:
            return "Give me the user id (e.g. `u00042`) and I will run a DSAR access request across all layers."
        r = self._call(ev, "run_dsar_access", user_id=uid)
        if "error" in r:
            return r["error"]
        f = ", ".join(f"{k}: {v}" for k, v in r["found"].items())
        return (f"**DSAR access for `{uid}` completed.** [E1]\n- Located: {f}\n- Consent: {r['consent']}\n"
                f"- Export holds {r['export']['event_count']} events. An audit record was written (subject stored as a hash).\n"
                "Erasure must be confirmed by a human in Govern -> DSAR.")

    def _funnel(self, ev) -> str:
        r = self._call(ev, "get_funnel")
        lines = ["**Session funnel (Gold)** [E1]"]
        for s in r["funnel"]:
            lines.append(f"- {s['step']}: {s['sessions']:,} sessions ({s['pct_of_start']}% of start)")
        worst = max(r["distortion"], key=lambda x: abs(x["distortion_pts"]))
        lines.append(f"\n**Data loss distorts this funnel:** for `{worst['source']}` {worst['step']} the measured conversion is "
                     f"{worst['measured_conversion_pct']}% vs a true {worst['true_conversion_pct']}% ({worst['distortion_pts']:+} pts).")
        if worst["measured_conversion_pct"] > 100:
            lines.append("A conversion above 100% is impossible, which is itself a symptom of upstream event loss: "
                         "checkout events are dropped or quarantined while order events are not.")
        return "\n".join(lines)

    def _audience(self, ev, ql) -> str:
        recipe = ("lapsed_breakfast" if re.search(r"lapsed|breakfast", ql) else
                  "cart_abandoners" if "abandon" in ql else "high_value")
        region = next((v for k, v in _REG.items() if re.search(rf"\b{k}\b", ql)), "ALL")
        r = self._call(ev, "preview_audience", recipe=recipe, region=region)
        if "error" in r:
            return r["error"]
        g = r["trust_gate"]
        lines = [f"**Audience preview: {r['audience']}** (rule: `{r['rule']}`) [E1]",
                 f"- Segment size {r['requested']:,}; eligible for {r['purpose']} in {region}: **{r['eligible']:,}**; DSAR-suppressed {r['suppressed_dsar']}.",
                 f"- Rules applied: {', '.join(r['rule_ids'])}."]
        if r["status"] == "BLOCKED_BY_TRUST_GATE":
            lines.append(f"- **Export is BLOCKED by the trust gate**: {g['failing_sources']} below {g['threshold']}. Approve the proposed fixes first.")
        else:
            lines.append(f"- Trust gate passed ({g['contributing_sources']}). Export is a human action in Discover & Act.")
        return "\n".join(lines)
