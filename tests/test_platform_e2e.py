"""The whole platform on the real pipeline: traffic -> gateway -> Kafka stand-in -> loader -> warehouse -> Sentinel modules, agents, approvals, erasure."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"

import json
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT)); sys.path.insert(0, str(ROOT / "tests"))
from sentinel import actions, agents, ids, livediscover, livegov, monitor, traffic  # noqa: E402
from sentinel.audit import subject_hash  # noqa: E402
from sentinel.service import Params, SentinelService  # noqa: E402
from sentinel.warehouse import Warehouse  # noqa: E402
from test_pipeline_e2e import Pipe  # noqa: E402


def send(base, event, key="demo-mobile-key"):
    req = urllib.request.Request(base + "/v1/events", data=json.dumps({"events": [event]}).encode(), method="POST", headers={"Content-Type": "application/json", "X-Api-Key": key})
    return json.loads(urllib.request.urlopen(req, timeout=10).read())


def test_the_whole_platform_on_real_pipeline_data():
    p = Pipe()
    try:
        traffic.contract_break(p.base)
        traffic.campaign_wave(p.base, "email", 25)
        traffic.loyalty_mismatch(p.base)
        out = traffic.rate_limit_story(p.base)                                   # last: it leaves the quota at 58, and 100 purchases against it lose 42
        p.sync()
        wh = Warehouse("sqlite:" + p.db)
        svc = SentinelService(wh, Params(quotas={"mobile_app": 58}), gateway=dict(url=p.base, token=None), actor="tester")
        snap = svc.load()
        # --- the four modules and the trust score all work on pipeline data -----------------------------------------------------
        by = {i["cause_code"] for i in snap.report["rec"]["incidents"]}
        assert "RATE_LIMIT" in by and snap.trust["mobile_app"]["score"] < 100 and snap.trust["overall"]["status"] in ("GREEN", "AMBER", "RED")
        assert {"TYPE_CHANGE", "FIELD_RENAMED"} <= set(snap.report["drift"].kind)
        assert livegov.may_i_use(snap, "gold", "marketing_email", "CA")["decision"] in ("ALLOW_CONSENTED_ONLY", "DENY")
        assert snap.funnel_customers["count"].iloc[0] > 0 and len(snap.customers) > 0
        # --- the Investigator explains and proposes; a person approves; the REAL gateway changes ---------------------------------
        r = agents.Orchestrator(svc, snap).ask("What happened?")
        assert "INC-" in r["answer"]
        pend = {a["kind"]: a for a in actions.list_actions(wh, "PROPOSED")}
        assert "raise_quota" in pend and "schema_fix" in pend
        ex = actions.ActionExecutor(svc)
        assert ex.decide(pend["raise_quota"]["action_id"], True, "approver")["ok"] and p.gw.quotas["mobile_app"] == pend["raise_quota"]["params"]["quota"] > 58
        assert ex.decide(pend["schema_fix"]["action_id"], True, "approver")["ok"]
        # --- the sender replays what was rejected; the incident clears; the monitor's alert resolves -------------------------------
        monitor.run_monitor(wh, svc.load())
        traffic.replay(p.base, out["outbox"])
        p.sync()
        after = svc.load()
        assert "RATE_LIMIT" not in {i["cause_code"] for i in after.report["rec"]["incidents"]}
        res = monitor.run_monitor(wh, after)
        assert any("RATE_LIMIT" in a["signature"] for a in monitor.list_alerts(wh, "resolved")) and res["resolved"]
        assert len(after.ls.quarantine) < len(snap.ls.quarantine) or snap.ls.quarantine.empty                       # the approved repair persisted into the new session
        # --- erasure: approved through the queue, then the loader refuses the same person's later events -----------------------
        uid = after.customers.sort_values("events").user_id.iloc[-1]
        aid = actions.propose(wh, "dsar_delete", f"Erase data subject {subject_hash(uid)}", dict(user_id=uid), "request", "governance")
        assert ex.decide(aid, True, "privacy-officer")["ok"] and livegov.dsar_locate(wh, uid)["total"] == 0
        ev = dict(event_id=ids.new_event_id(), event_type="offer_viewed", ts=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z"), user_id=uid, region="US", schema_version=1,
                  payload=dict(offer_id="O1", campaign_id="C1", channel="in_app", app_version="5.1.0", device_id="d1"))
        assert send(p.base, ev)["accepted"] == 1                                                               # the gateway accepts it: it does not know
        p.sync()
        assert p.loader.totals["suppressed"] >= 1 and livegov.dsar_locate(wh, uid)["total"] == 0               # the loader does
        assert uid not in set(svc.load().customers.user_id)
    finally:
        p.close()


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
