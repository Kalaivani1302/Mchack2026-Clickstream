"""The agents: routing, grounded answers with evidence, proposals instead of actions, and the read-only guarantee."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"

import json
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace as NS

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from sentinel import actions, agents  # noqa: E402
from sentinel.audit import subject_hash  # noqa: E402
from sentinel.seed import seed_warehouse  # noqa: E402
from sentinel.service import SentinelService  # noqa: E402
from sentinel.warehouse import Warehouse  # noqa: E402

DATA = ("raw_events", "manifest", "kafka_log", "gateway_attempts", "consent_log", "bronze_events", "quarantine", "suppressed_subjects", "schema_fixes", "audience_exports")
_C = {}


def fresh(n=900):
    wh = Warehouse("sqlite:" + str(Path(tempfile.mkdtemp()) / "w.db")); seed_warehouse(wh, customers=n)
    return wh, SentinelService(wh, actor="tester")


def shared():
    if "x" not in _C:
        wh, svc = fresh(); _C["x"] = (wh, svc, svc.load())
    return _C["x"]


def counts(wh):
    return {t: len(wh.table_rows(t)) for t in DATA}


def test_questions_go_to_the_right_specialist():
    r = agents.Orchestrator.route
    assert r("What happened?") == "investigator" and r("why is trust low for mobile_app") == "investigator" and r("is conversion safe to decide on?") == "investigator"
    assert r("Can I use this for a Canada email campaign?") == "governance" and r("where is personal data leaking") == "governance" and r("erase c00042") == "governance"
    assert r("show me the funnel") == "activation" and r("preview the lapsed buyers audience") == "activation" and r("who are my segments") == "activation"


def test_the_investigator_explains_with_evidence_and_only_proposes():
    wh, svc = fresh()
    snap = svc.load(); before = counts(wh)
    o = agents.Orchestrator(svc, snap)
    r = o.ask("What happened?")
    assert r["agent"] == "Investigator" and r["mode"] == "offline" and "INC-" in r["answer"] and "Overall trust" in r["answer"]
    assert {"get_overview", "get_incidents", "get_drift"} <= {e["tool"] for e in r["evidence"]}
    assert counts(wh) == before                                                                                 # asking changed no data
    pend = {a["kind"]: a for a in actions.list_actions(wh, "PROPOSED")}
    assert {"raise_quota", "reconsume", "schema_fix"} <= set(pend) and set(r["proposals"]) <= {a["action_id"] for a in actions.list_actions(wh)}
    rl = next(i for i in snap.report["rec"]["incidents"] if i["cause_code"] == "RATE_LIMIT")
    assert pend["raise_quota"]["params"] == dict(source="mobile_app", quota=int(rl["evidence"]["recommended_quota"]))      # the number comes from the evidence
    n = len(actions.list_actions(wh))
    agents.Orchestrator(svc, svc.load()).ask("what happened again?")
    assert len(actions.list_actions(wh)) == n                                                                    # no duplicate proposals
    kpi = o.ask("Is the offer conversion KPI safe to decide on?")
    assert "KPI verdict" in kpi["answer"] and "Audience release" in kpi["answer"]


def test_governance_answers_policy_finds_pii_and_refuses_to_erase_by_itself():
    wh, svc, snap = shared()
    o = agents.Orchestrator(svc, snap)
    p = o.ask("Can I use this for a Canada email campaign?")
    assert p["agent"] == "Governance" and "POL-CA-EML-001" in p["answer"] and "ALLOW_CONSENTED_ONLY" in p["answer"] and p["evidence"][0]["tool"] == "may_i_use"
    assert "No." in o.ask("Can I use raw data for a US marketing email?")["answer"].split("\n")[0]
    assert "Which region" in o.ask("may I use this for an email campaign?")["answer"]
    pii = o.ask("Where is personal data leaking into free text?")
    assert "delivery_note" in pii["answer"] and "mobile_app" in pii["answer"] and "***" in pii["answer"]


def test_an_erasure_request_becomes_a_proposal_and_never_an_action():
    wh, svc = fresh(600)
    snap = svc.load(); uid = snap.customers.sort_values("events").user_id.iloc[-1]
    before = counts(wh)
    r = agents.Orchestrator(svc, snap).ask(f"please delete {uid} under a GDPR request")
    assert "cannot erase" in r["answer"] and len(r["proposals"]) == 1 and counts(wh) == before                    # nothing was deleted
    a = actions.list_actions(wh, "PROPOSED")[0]
    assert a["kind"] == "dsar_delete" and a["params"] == dict(user_id=uid) and uid not in a["title"] and subject_hash(uid) in a["title"]
    assert uid not in r["answer"] and subject_hash(uid) in r["answer"]                                           # the chat never echoes the identifier back
    acc = agents.Orchestrator(svc, snap).ask(f"what data do we hold for {uid}?")
    assert "Data held for subject" in acc["answer"] and "export" in acc["answer"] and counts(wh) == before


def test_activation_explains_funnels_segments_and_which_gate_blocks_an_audience():
    wh, svc, snap = shared()
    o = agents.Orchestrator(svc, snap)
    f = o.ask("Show me the funnel and where we lose people")
    assert f["agent"] == "Activation" and "Message sent" in f["answer"] and "Order completed" in f["answer"] and "Biggest drop" in f["answer"]
    s = o.ask("who are my segments?")
    assert all(n in s["answer"] for n in ("Loyal buyers", "Engaged, not buying", "Lapsed buyers", "Low activity"))
    a = o.ask("preview the activated win-back audience")
    assert "Audience: Activated an offer, no purchase" in a["answer"] and ("BLOCKED" in a["answer"] or "Trust gate passed" in a["answer"])
    assert a["evidence"][0]["tool"] == "preview_audience" and "eligible_users" not in json.dumps(a["evidence"])         # no customer list leaks into the chat


def test_the_daily_brief_covers_all_three_areas():
    wh, svc, snap = shared()
    b = agents.Orchestrator(svc, snap).ask("give me the morning brief")
    assert b["agent"] == "Orchestrator" and "Overall trust" in b["answer"] and "**Governance:**" in b["answer"] and "**Activation:**" in b["answer"]
    assert {e["tool"] for e in b["evidence"]} >= {"get_overview", "scan_pii", "preview_audience"}


def test_no_agent_tool_can_approve_export_erase_or_change_data():
    names = set(agents.SPEC)
    assert not names & agents.FORBIDDEN_TOOLS
    for ag in agents.AGENTS.values():
        assert set(ag["tools"]) <= names
    wh, svc = fresh(500); snap = svc.load(); before = counts(wh)
    t = agents.LiveTools(svc, snap)
    every = {"get_overview": {}, "get_incidents": {}, "get_kpi_decision": {}, "get_drift": {}, "get_trust": {}, "get_trust_history": {}, "get_alerts": {}, "scan_pii": {},
             "may_i_use": dict(dataset="gold", purpose="analytics", region="US"), "locate_subject": dict(user_id=snap.customers.user_id.iloc[0]), "get_funnel": {},
             "get_segments": {}, "preview_audience": dict(recipe="lapsed_buyers"), "list_pending_actions": {}}
    for name, args in every.items():
        out = agents.run_tool(t, list(agents.SPEC), name, args)
        assert "error" not in out, (name, out)
        json.dumps(out)                                                                                           # every result is plain JSON
    assert counts(wh) == before
    assert "not available" in agents.run_tool(t, agents.AGENTS["activation"]["tools"], "scan_pii", {})["error"]    # an agent cannot borrow another's tools
    assert "not available" in agents.run_tool(t, list(agents.SPEC), "dsar_delete", dict(user_id="x"))["error"]
    p = agents.run_tool(t, list(agents.SPEC), "propose_action", dict(kind="dsar_delete", title="x", params=dict(user_id="c00001"), rationale="t"))
    assert p["status"] == "PROPOSED" and counts(wh) == before and "error" in agents.run_tool(t, list(agents.SPEC), "propose_action", dict(kind="drop_tables", title="x", params={}, rationale="t"))


def test_claude_mode_runs_the_tool_loop_with_only_that_agents_tools():
    wh, svc = fresh(900); snap = svc.load()                                                                       # big enough for a real rate-limit incident
    calls = []

    class Msgs:
        def create(self, **kw):
            calls.append(kw)
            n = len(calls)
            if n == 1:
                return NS(stop_reason="tool_use", content=[NS(type="tool_use", id="t1", name="get_incidents", input={})])
            if n == 2:
                rl = next(i for i in snap.report["rec"]["incidents"] if i["cause_code"] == "RATE_LIMIT")
                return NS(stop_reason="tool_use", content=[NS(type="tool_use", id="t2", name="propose_action",
                                                              input=dict(kind="raise_quota", title="Raise quota", params=dict(source="mobile_app", quota=int(rl["evidence"]["recommended_quota"])), rationale="429s"))])
            assert kw["messages"][-1]["content"][0]["type"] == "tool_result"
            return NS(stop_reason="end_turn", content=[NS(type="text", text="Rate limit; I queued a quota proposal.")])
    o = agents.Orchestrator(svc, snap, api_key="fake"); o.client = NS(messages=Msgs())
    r = o.ask("why are mobile events missing?")
    assert r["mode"] == "claude" and r["agent"] == "Investigator" and r["answer"].startswith("Rate limit")
    assert [e["tool"] for e in r["evidence"]] == ["get_incidents", "propose_action"] and len(r["proposals"]) == 1
    offered = {t["name"] for t in calls[0]["tools"]}
    assert offered == set(agents.AGENTS["investigator"]["tools"]) and "scan_pii" not in offered                  # the model only sees its own agent's tools
    assert "only PROPOSE" in calls[0]["system"] and actions.list_actions(wh, "PROPOSED")[0]["kind"] == "raise_quota"

    class Boom:
        class messages:
            @staticmethod
            def create(**kw): raise RuntimeError("network down")
    o.client = Boom()
    r = o.ask("What happened?")
    assert r["mode"] == "offline" and "INC-" in r["answer"] and "Claude API unavailable" in r["answer"]            # degrades gracefully


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for n, f in tests:
        try:
            f(); print(f"PASS  {n}")
        except Exception as e:
            import traceback; failed += 1; print(f"FAIL  {n}: {type(e).__name__}: {e}"); traceback.print_exc()
    print(f"\n{len(tests) - failed}/{len(tests)} passed")
    sys.exit(1 if failed else 0)
