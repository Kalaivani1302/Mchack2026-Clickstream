"""The monitor agent and the approval queue, against the seeded week and a real gateway."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"

import json
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT)); sys.path.insert(0, str(ROOT / "tests"))
from gateway.server import make_server  # noqa: E402
from sentinel import actions, monitor  # noqa: E402
from sentinel.audit import read_audit, subject_hash  # noqa: E402
from sentinel.seed import seed_warehouse  # noqa: E402
from sentinel.service import SentinelService  # noqa: E402
from sentinel.warehouse import Warehouse  # noqa: E402


def fresh(customers=900):
    wh = Warehouse("sqlite:" + str(Path(tempfile.mkdtemp()) / "w.db"))
    info = seed_warehouse(wh, customers=customers)
    return wh, SentinelService(wh, actor="tester"), info


def test_the_monitor_raises_one_alert_per_problem_and_keeps_the_trust_history():
    wh, svc, info = fresh(1500)                                                                                # the demo size: reported conversion falls just under the target
    snap = svc.load()
    r1 = monitor.run_monitor(wh, snap)
    kinds = {a["kind"] for a in r1["new"]}
    assert {"INCIDENT", "TRUST", "DRIFT", "PII", "KPI"} <= kinds, kinds
    assert any("RATE_LIMIT" in a["signature"] and a["severity"] in ("HIGH", "MEDIUM") for a in r1["new"])
    hist = monitor.trust_history(wh)
    assert {h["source"] for h in hist} == set(snap.trust) and len(hist) == len(snap.trust)
    r2 = monitor.run_monitor(wh, svc.load())                                                                   # nothing changed: nothing is re-announced
    assert r2["new"] == [] and r2["resolved"] == [] and len(monitor.trust_history(wh)) == 2 * len(snap.trust)
    first = monitor.list_alerts(wh, "open")[0]
    assert monitor.ack_alert(wh, first["alert_id"], "tester") and not monitor.ack_alert(wh, first["alert_id"], "tester")
    assert monitor.run_monitor(wh, svc.load())["new"] == []                                                    # an acknowledged problem is still known, so no repeat alert
    assert any(a["action"] == "ALERT_ACKNOWLEDGED" for a in read_audit(wh))


def test_alerts_resolve_themselves_when_an_approved_repair_clears_the_problem():
    wh, svc, info = fresh()
    monitor.run_monitor(wh, svc.load())
    snap = svc.load()
    drift_alerts = [a for a in monitor.list_alerts(wh, "open") if a["kind"] == "DRIFT"]
    target = next(r for r in snap.report["drift"].itertuples() if r.kind == "TYPE_CHANGE")
    aid = actions.propose(wh, "schema_fix", "coerce", dict(drift_id=target.drift_id), "test", "copilot")
    res = actions.ActionExecutor(svc).decide(aid, True, "approver")
    assert res["ok"] and res["result"]["recovered"] > 0
    out = monitor.run_monitor(wh, svc.load())
    assert out["resolved"], "the TYPE_CHANGE alert should have cleared"
    assert all(a["status"] != "open" for a in monitor.list_alerts(wh) if f"|{target.event_type}|{target.field}|TYPE_CHANGE" in a["signature"])


def test_new_alerts_reach_a_webhook_and_a_dead_webhook_does_not_break_the_monitor():
    got = []

    class H(BaseHTTPRequestHandler):
        def do_POST(s):
            got.append(json.loads(s.rfile.read(int(s.headers["Content-Length"]))))
            s.send_response(200); s.end_headers()
        def log_message(s, *a): pass
    srv = HTTPServer(("127.0.0.1", 0), H); threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        wh, svc, _ = fresh(600)
        n = monitor.WebhookNotifier(f"http://127.0.0.1:{srv.server_address[1]}/hook")
        r = monitor.run_monitor(wh, svc.load(), n)
        assert r["notified"] == len(r["new"]) == len(got) > 0 and got[0]["text"].startswith("[") and "alert_id" in got[0]["alert"]
        wh2, svc2, _ = fresh(600)
        dead = monitor.WebhookNotifier("http://127.0.0.1:9/none", timeout=0.5)
        r2 = monitor.run_monitor(wh2, svc2.load(), dead)
        assert r2["notified"] == 0 and dead.errors == len(r2["new"]) and len(monitor.list_alerts(wh2, "open")) == len(r2["new"])
    finally:
        srv.shutdown()


def test_nothing_runs_until_a_person_approves_and_every_decision_is_audited():
    wh, svc, info = fresh()
    ex = actions.ActionExecutor(svc)
    snap = svc.load()
    q0 = len(snap.ls.quarantine)
    d = next(r for r in snap.report["drift"].itertuples() if r.kind == "TYPE_CHANGE")
    a1 = actions.propose(wh, "schema_fix", "Repair order_total", dict(drift_id=d.drift_id), "string amounts", "investigator")
    assert actions.propose(wh, "schema_fix", "again", dict(drift_id=d.drift_id), "dup", "investigator") == a1                  # no duplicate proposals
    assert len(svc.load().ls.quarantine) == q0 and actions.list_actions(wh, "PROPOSED")[0]["action_id"] == a1                   # proposing changes nothing
    assert ex.decide(a1, False, "approver", "not now")["status"] == "REJECTED" and len(svc.load().ls.quarantine) == q0
    a2 = actions.propose(wh, "schema_fix", "Repair order_total (again)", dict(drift_id=d.drift_id), "string amounts", "investigator")
    assert a2 != a1
    ok = ex.decide(a2, True, "approver")
    assert ok["ok"] and ok["result"]["recovered"] > 0 and len(svc.load().ls.quarantine) < q0                                    # only now did the data change
    assert ex.decide(a2, True, "someone-else")["ok"] is False                                                                    # cannot be approved twice
    trail = [(a["action"], a["actor"]) for a in read_audit(wh) if a["action"].startswith("ACTION_")]
    assert ("ACTION_PROPOSED", "investigator") in trail and ("ACTION_REJECTED", "approver") in trail and ("ACTION_APPROVED", "approver") in trail
    again = svc.load()                                                                                                           # a new session: the repair is remembered
    assert len(again.ls.quarantine) < q0 and any(f["fix_id"] for f in [dict(fix_id=r["fix_id"]) for r in wh.table_rows("schema_fixes")])


def test_approved_quota_and_reconsume_reach_the_real_gateway():
    wh, svc, info = fresh(500)
    srv, gw = make_server("127.0.0.1", 0, tempfile.mkdtemp(), quotas={"mobile_app": 58})
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        svc.gateway = dict(url=f"http://127.0.0.1:{srv.server_address[1]}", token=None)
        ex = actions.ActionExecutor(svc)
        a = actions.propose(wh, "raise_quota", "Raise the mobile quota", dict(source="mobile_app", quota=140), "peak demand 123/min", "investigator")
        assert gw.quotas["mobile_app"] == 58
        r = ex.decide(a, True, "approver")
        assert r["ok"] and gw.quotas["mobile_app"] == 140                                                                         # the gateway really changed
        b = actions.propose(wh, "reconsume", "Re-read the missing offsets", {}, "sink drop", "investigator")
        assert ex.decide(b, True, "approver")["ok"]
    finally:
        srv.shutdown()
    nogw = SentinelService(wh, actor="tester")
    c = actions.propose(wh, "raise_quota", "no gateway", dict(source="mobile_app", quota=99), "x", "investigator")
    r = actions.ActionExecutor(nogw).decide(c, True, "approver")
    assert r["status"] == "FAILED" and "no gateway" in r["message"] and actions.list_actions(wh, "FAILED")


def test_audience_export_is_rechecked_at_approval_and_consent_cannot_be_overridden():
    wh, svc, info = fresh()
    ex = actions.ActionExecutor(svc)
    a = actions.propose(wh, "export_audience", "Release lapsed buyers", dict(recipe="lapsed_buyers", purpose="marketing_email", region="CA"), "win-back", "activation")
    snap = svc.load()
    blocked = snap.trust["mobile_app"]["score"] < svc.params.trust_gate
    r = ex.decide(a, True, "approver")
    assert r["ok"] != blocked or not blocked                                                                                      # blocked by the gate unless the data is healthy
    b = actions.propose(wh, "export_audience", "Release with override", dict(recipe="lapsed_buyers", purpose="marketing_email", region="CA", override_reason="CMO ticket 9"), "win-back", "activation")
    r2 = ex.decide(b, True, "approver")
    assert r2["ok"] and r2["result"]["released"] > 0
    cust = svc.load().customers.set_index("user_id")
    released = {x["user_id"] for x in wh.table_rows("audience_exports")}
    assert released and all(cust.consent_marketing_email.get(u) == "granted" for u in released)                                  # Canada is opt-in: no override changes that
    assert any(a_["action"] == "AUDIENCE_EXPORT_OVERRIDE" for a_ in read_audit(wh))


def test_erasure_through_the_queue_leaves_no_identifier_anywhere():
    wh, svc, info = fresh(500)
    snap = svc.load()
    uid = snap.customers.sort_values("events").user_id.iloc[-1]
    aid = actions.propose(wh, "dsar_delete", f"Erase data subject {subject_hash(uid)}", dict(user_id=uid), "erasure request #4411", "governance")
    r = actions.ActionExecutor(svc).decide(aid, True, "privacy-officer")
    assert r["ok"] and r["result"]["erased"] > 0
    dump = json.dumps({t: wh.table_rows(t) for t in ("proposed_actions", "action_audit", "suppressed_subjects", "audience_exports", "alerts", "schema_fixes")}, default=str)
    assert f'"{uid}"' not in dump and uid not in dump, "the erased person's id survives somewhere"
    assert subject_hash(uid) in dump
    for t in ("raw_events", "manifest", "kafka_log", "consent_log"):
        assert not [x for x in wh.table_rows(t) if x["user_id"] == uid]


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
