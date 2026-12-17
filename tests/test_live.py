"""End-to-end tests: real gateway server + SDK-style client + Sentinel reconciliation/decision layer."""
from __future__ import annotations

import sys
import tempfile
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "gateway"))

from gateway.server import make_server
from gateway.sim_client import SimClient
from sentinel import ids
from sentinel.live import LiveStore, live_report
from sentinel.schema import apply_fix, propose_fix, repair_preview


class Env:
    def __init__(self, quota=1000):
        self.tmp = tempfile.TemporaryDirectory()
        self.srv, self.gw = make_server("127.0.0.1", 0, self.tmp.name, quotas={"mobile_app": quota, "pos": 1000, "loyalty_platform": 1000})
        self.base = f"http://127.0.0.1:{self.srv.server_address[1]}"
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.now = datetime.now(timezone.utc)

    def cfg(self, **kw):
        return self.gw.configure(kw)

    def close(self):
        self.srv.shutdown(); self.tmp.cleanup()

    def live(self):
        return LiveStore(self.tmp.name)


def pl(i, **kw):
    return dict(offer_id="OFF1", campaign_id="CMP1", channel="in_app", app_version="5.1.0", device_id=f"d{i}", **kw)


def campaign(env: Env, n_users=50, n_orders=30, burst_quota=5):
    """The campaign that looked like it failed: a promo burst exceeds the API quota, purchases are rejected."""
    c = SimClient(env.base)
    t_act = env.now - timedelta(seconds=3000)
    views, acts, orders = [], [], []
    for i in range(n_users):
        u, rg = f"c{i:03d}", ("US" if i % 3 else "CA")
        views.append(c.event("offer_viewed", u, rg, pl(i, placement="home_banner"), ts=t_act - timedelta(seconds=60)))
        acts.append(c.event("offer_activated", u, rg, pl(i), ts=t_act))
        if i < n_orders:
            orders.append(c.event("order_completed", u, rg, dict(order_id=f"O{i:04d}", order_total=10.0 + i,
                                  currency="CAD" if rg == "CA" else "USD", store_id="S001", channel="in_app", offer_id="OFF1",
                                  app_version="5.1.0", device_id=f"d{i}"), ts=t_act + timedelta(seconds=120)))
    c.manifest(views + acts + orders)
    env.cfg(quota=1000, reset_window=True)
    for k in range(0, len(views + acts), 25):
        assert c.send((views + acts)[k:k + 25])[0] == 200
    env.cfg(quota=burst_quota, reset_window=True)
    for o in orders:
        c.send([o])
    return c, orders


def test_rate_limit_story_detect_explain_fix_unblock():
    env = Env()
    try:
        c, orders = campaign(env)
        assert 0 < len(c.outbox) < 30 and len(c.outbox) >= 20                 # most purchases were rejected with 429
        ls = env.live()
        rep = live_report(ls, grace_s=60, window_s=1800, target=0.30, quotas={"mobile_app": 5})
        inc = next(i for i in rep["rec"]["incidents"] if i["cause_code"] == "RATE_LIMIT")
        assert inc["events"] == len(c.outbox) and inc["stage"] == "gateway" and inc["severity"] == "HIGH"
        assert inc["event_types"] == ["order_completed"] and "conversion" in inc["consequence"]
        assert inc["evidence"]["gateway_status_counts"][429] == len(c.outbox) and inc["evidence"]["configured_quota"] == 5
        assert "Raise the gateway quota" in inc["action"]
        # the KPI says the verdict is not safe, and the true value lies inside the range
        k = rep["kpi"]
        assert k["status"] == "NOT_SAFE_TO_DECIDE" and k["reported"] < 0.30
        assert k["lower"] <= k["exact_from_manifest"] <= k["upper"] and abs(k["exact_from_manifest"] - 0.6) < 1e-9
        # the audience is blocked and the phantom members are identified against the source manifest
        r = rep["release"]
        assert r["status"] == "BLOCKED" and r["proven_phantom"] == len(c.outbox) and r["truth_members"] == 20
        # approved remediation: raise quota, replay the SDK queue (idempotent)
        env.cfg(quota=500, reset_window=True)
        pending = len(c.outbox)
        assert c.replay_outbox() == pending
        assert c.replay_outbox() == 0
        ls.reload()
        rep = live_report(ls, grace_s=60, window_s=1800, target=0.30)
        assert rep["rec"]["summary"]["missing"] == 0
        k = rep["kpi"]
        assert k["status"] == "SAFE_PASS" and abs(k["reported"] - k["exact_from_manifest"]) < 1e-9
        assert rep["release"]["proven_phantom"] == 0 and rep["release"]["members"] == 20
        assert rep["release"]["status"] in ("READY", "WARNING")
        assert not any(i["cause_code"] == "LATE_ARRIVAL" for i in rep["rec"]["incidents"])   # replay landed promptly after acceptance
    finally:
        env.close()


def test_consent_history_and_policy_at_point_of_use():
    env = Env()
    try:
        c, orders = campaign(env)
        env.cfg(quota=500, reset_window=True); c.replay_outbox()
        for i in range(50):
            rg = "US" if i % 3 else "CA"
            if rg == "CA" and i % 2 == 0:
                c._post("/v1/consent", dict(user_id=f"c{i:03d}", region=rg, purpose="marketing_email", status="granted",
                                            effective_at=(env.now - timedelta(days=5)).isoformat()))
        withdrawn = next(f"c{i:03d}" for i in range(30, 50) if i % 3)           # a US member with no purchase
        c._post("/v1/consent", dict(user_id=withdrawn, region="US", purpose="marketing_email", status="granted",
                                    effective_at=(env.now - timedelta(days=5)).isoformat()))
        before = live_report(env.live(), window_s=1800)["release"]
        assert withdrawn in before["eligible_users"]
        c._post("/v1/consent", dict(user_id=withdrawn, region="US", purpose="marketing_email", status="withdrawn"))
        after = live_report(env.live(), window_s=1800)["release"]
        assert withdrawn not in after["eligible_users"] and after["eligible"] == before["eligible"] - 1
        ca = [r for r in after["excluded_consent"] if r["rule_id"] == "POL-CA-EML-001"]
        assert ca and all(r["consent"] != "granted" for r in ca)                   # CA is opt-in: unknown is excluded
        assert not any(r["rule_id"] == "POL-US-EML-001" and r["consent"] == "unknown" for r in after["excluded_consent"])
    finally:
        env.close()


def test_sink_drop_duplicates_and_late_arrival():
    env = Env()
    try:
        c = SimClient(env.base)
        env.cfg(sink_drop_pct=20, dup_pct=15, sink_delay_s=120)
        evs = [c.event("offer_viewed", f"u{i:03d}", "US", pl(i, placement="push"), ts=env.now - timedelta(seconds=900)) for i in range(120)]
        c.manifest(evs)
        for k in range(0, 120, 20):
            assert c.send(evs[k:k + 20])[0] == 200
        ls = env.live()
        now = pd.Timestamp(env.now).tz_localize(None) + pd.Timedelta(seconds=300)    # after the delayed rows have landed
        rec = live_report(ls, now=now, grace_s=60)["rec"]
        s = rec["summary"]
        sink = next(i for i in rec["incidents"] if i["cause_code"] == "SINK_DROP")
        assert sink["stage"] == "warehouse" and sink["events"] == s["missing"] and 10 <= s["missing"] <= 40
        assert sink["evidence"]["missing_offsets"] == sink["events"] and sink["evidence"]["ranges"]
        assert any(i["cause_code"] == "DUPLICATE_DELIVERY" for i in rec["incidents"]) and s["duplicated"] > 0
        assert s["delayed"] > 0 and s["landed"] == 0                                 # every landed row arrived after the grace period
        assert s["landed"] + s["delayed"] + s["missing"] + s["pending"] == 120
        # approved remediation: re-consume Kafka offsets (idempotent)
        assert env.gw.replay_sink()["replayed"] == sink["events"] and env.gw.replay_sink()["replayed"] == 0
        assert live_report(env.live(), now=now, grace_s=60)["rec"]["summary"]["missing"] == 0
    finally:
        env.close()


def test_event_id_rules_and_collision_guard():
    env = Env()
    try:
        c = SimClient(env.base)
        e = c.event("offer_viewed", "u1", "US", pl(1, placement="home_banner"))
        assert ids.is_valid(e["event_id"]) and len(e["event_id"]) == 16 and e["event_id"].isdigit()
        assert abs((ids.created_at(e["event_id"]) - datetime.fromisoformat(e["ts"].replace("Z", "+00:00"))).total_seconds()) < 1   # id encodes event time
        bad = [dict(e, event_id="evt_abc"), dict(e, event_id=int(e["event_id"])), dict(e, event_id=e["event_id"][:15]), dict(e, event_id="0" + e["event_id"][1:])]
        for b in bad:                                                                   # not a 16-digit STRING: rejected as malformed
            assert c._post("/v1/events", {"events": [b]})[0] == 400, b["event_id"]
        assert c._post("/v1/manifest", {"events": [dict(event_id="123")]})[0] == 400
        assert c.send([e])[0] == 200
        st, out = c.send([e])                                                           # identical replay: idempotent
        assert st == 200 and out["results"][0]["result"] == "duplicate_ignored" and out["accepted"] == 0
        other = dict(e, user_id="someone-else")                                         # same id, DIFFERENT event: a collision, not a replay
        st, out = c._post("/v1/events", {"events": [other]})
        assert st == 409 and "collision" in out["error"]
        assert env.gw.stats()["status_counts"]["409"] == 1
        # the guard matters: without it the second, different event would have been silently dropped as a "duplicate"
        assert len(env.live().st["warehouse"]) == 1
    finally:
        env.close()


def test_campaign_lifecycle_by_channel_and_compliance_severity():
    env = Env()
    try:
        cp = SimClient(env.base, "campaign_platform")
        t = env.now - timedelta(seconds=900)
        base = dict(campaign_id="CMP1", variant_id="A", locale="en-US")
        mk = lambda et, ch, sec, **kw: cp.event(et, "u1", "US", dict(channel=ch, **base, **kw), ts=t + timedelta(seconds=sec))
        sent = mk("campaign_message_sent", "email", 0, message_id="M1", email_type="promotional", template_id="T1")
        deliv = mk("campaign_message_delivered", "email", 5, message_id="M1")
        unsub = mk("campaign_message_unsubscribed", "sms", 8, unsubscribe_method="reply_stop", unsubscribe_scope="all_marketing")
        bounce = mk("campaign_message_failed", "push", 9, message_id="M2", push_platform="ios", failure_reason="token_expired")
        wrong = mk("campaign_message_sent", "email", 10, message_id="M3", push_provider="apns")      # a push attribute on an email event
        allev = [sent, deliv, unsub, bounce, wrong]
        cp.manifest(allev)
        for e in allev[:2] + allev[3:]:
            assert cp.send([e])[0] == 200
        rep = live_report(env.live(), grace_s=60)
        missing = {i["cause_code"]: i for i in rep["rec"]["incidents"]}
        lost = next(i for i in rep["rec"]["incidents"] if "campaign_message_unsubscribed" in i["event_types"])
        assert lost["severity"] == "HIGH" and lost["by_channel"] == {"sms": 1} and "Opt-outs" in lost["consequence"]
        assert "Consent Compliance" in lost["affected"]["dashboards"] and "Suppression list" in lost["affected"]["audiences"]
        q = rep["quarantine"]
        assert list(q.reason_code) == ["CHANNEL_MISMATCH"] and list(q.field) == ["push_provider"]
        assert len(rep["rec"]["ledger"]) >= 3 and set(rep["rec"]["events"].channel) == {"email", "sms", "push"}
    finally:
        env.close()


def test_manifest_id_collision_is_reported_not_hidden():
    env = Env()
    try:
        a, b = SimClient(env.base, seed=1), SimClient(env.base, "pos", seed=1)       # same seed + same second = the same "random" id
        t = env.now - timedelta(seconds=600)
        e1 = a.event("offer_viewed", "u1", "US", pl(1, placement="push"), ts=t)
        e2 = b.event("order_completed", "u2", "US", dict(order_id="P1", order_total=5.0, currency="USD", store_id="S9", channel="pos", app_version="p", device_id="t"), ts=t)
        assert e1["event_id"] == e2["event_id"]
        a.manifest([e1]); b.manifest([e2])
        rep = live_report(env.live(), grace_s=60)["rec"]
        inc = next(i for i in rep["incidents"] if i["cause_code"] == "EVENT_ID_COLLISION")
        assert inc["severity"] == "HIGH" and inc["evidence"]["colliding_ids"] == 1 and inc["evidence"]["sources"] == ["mobile_app", "pos"]
        # unseeded clients never share an id stream
        x, y = SimClient(env.base), SimClient(env.base, "pos")
        assert len({x.event("offer_viewed", "u", "US", {}, ts=t)["event_id"] for _ in range(200)} | {y.event("offer_viewed", "u", "US", {}, ts=t)["event_id"] for _ in range(200)}) == 400
    finally:
        env.close()


def test_gateway_status_codes_and_value_at_risk_trusted_only():
    env = Env(quota=1000)
    try:
        c = SimClient(env.base)
        assert c._post("/v1/events", {"events": []}, key="bad")[0] == 401
        assert c._post("/v1/events", None, raw=b"{not json")[0] == 400
        assert c._post("/v1/events", None, raw=b"x" * (65 * 1024))[0] == 413
        # a trusted POS order and an app order are both lost; only the POS amount is reported as value at risk
        pos = SimClient(env.base, "pos")
        t = env.now - timedelta(seconds=600)
        po = pos.event("order_completed", "c1", "US", dict(order_id="P1", order_total=40.0, currency="USD", store_id="S9", channel="pos",
                       app_version="pos-1.0", device_id="t1"), ts=t)
        ao = c.event("order_completed", "c2", "US", dict(order_id="A1", order_total=25.0, currency="USD", store_id="S9", channel="in_app",
                     app_version="5.1.0", device_id="d2"), ts=t)
        pos.manifest([po]); c.manifest([ao])                                          # manifests recorded, events never delivered
        rec = live_report(env.live(), grace_s=60)["rec"]
        v = {i["source"]: i for i in rec["incidents"]}
        assert v["pos"]["reporting_value_at_risk"] == 40.0 and v["pos"]["unverified_value"] is None
        assert v["mobile_app"]["reporting_value_at_risk"] is None and v["mobile_app"]["unverified_value"] == 25.0
        assert v["mobile_app"]["cause_code"] in ("UNDELIVERED_IN_SDK_QUEUE", "GATEWAY_REJECT_UNATTRIBUTED")
    finally:
        env.close()


def test_schema_guardian_preview_repair_and_unrepairable():
    env = Env()
    try:
        c = SimClient(env.base)
        t = env.now - timedelta(seconds=900)
        ev = []
        for i in range(12):   # string order_total (type change) from app 5.2.0
            ev.append(c.event("order_completed", f"u{i}", "US", dict(order_id=f"S{i}", order_total="350", currency="USD", store_id="S1", channel="in_app",
                              app_version="5.2.0", device_id="d"), ts=t))
        for i in range(8):    # renamed field offer_id -> offerId
            ev.append(c.event("offer_activated", f"v{i}", "US", dict(offerId="OFF1", campaign_id="C", channel="in_app", app_version="5.2.0", device_id="d"), ts=t))
        ev.append(c.event("order_completed", "w1", "US", dict(order_total=9.0, currency="USD", store_id="S1", channel="in_app", app_version="5.2.0", device_id="d"), ts=t))  # no order_id
        ev.append(c.event("offer_viewed", None, "US", pl(1), ts=t))                      # missing customer id
        c.manifest(ev)
        assert c.send(ev)[0] == 200
        ls = env.live()
        d = ls.drift
        assert {"TYPE_CHANGE", "FIELD_RENAMED", "MISSING_REQUIRED"} <= set(d.kind)
        assert "NEW_FIELD" not in set(d.kind)                                          # folded into the rename
        assert {"order_id", "user_id"} <= set(d[d.kind == "MISSING_REQUIRED"].field)
        for kind, n in (("TYPE_CHANGE", 12), ("FIELD_RENAMED", 8)):
            total_q = len(ls.quarantine)
            d = ls.drift
            fx = propose_fix(ls, d[d.kind == kind].drift_id.iloc[0])
            pv = repair_preview(ls, fx)
            assert fx["requires_approval"] and pv["would_recover"] == n and pv["remaining"] == 0
            assert pv["samples"][0]["valid_after"] and pv["samples"][0]["before"] != pv["samples"][0]["after"]
            assert len(ls.quarantine) == total_q                                       # preview changes nothing
            res = apply_fix(ls, fx)
            assert res["recovered"] == n
        left = ls.quarantine
        assert len(left) == 2 and set(left.reason_code) == {"MISSING_REQUIRED"}         # unrepairable records stay quarantined, originals kept
        assert all(isinstance(p, dict) for p in left.payload if p is not None)
        fx = propose_fix(ls, ls.drift[ls.drift.field == "order_id"].drift_id.iloc[0])
        assert not fx["recoverable"] and fx["action"] == "escalate" and repair_preview(ls, fx)["would_recover"] == 0
    finally:
        env.close()


def test_loyalty_cross_system_integrity():
    env = Env()
    try:
        app, loy = SimClient(env.base), SimClient(env.base, "loyalty_platform")
        t = env.now - timedelta(seconds=900)
        orders = [app.event("order_completed", f"m{i}", "US", dict(order_id=f"O{i}", order_total=10.0 + i, currency="USD", store_id="S1",
                  channel="in_app", app_version="5.1.0", device_id="d"), ts=t) for i in range(1, 11)]
        cred = lambda oid, pts, uid="m": loy.event("loyalty_points_credited", uid, "US", dict(order_id=oid, points=pts, ledger_id="L" + oid + str(pts)), ts=t + timedelta(seconds=30))
        credits = [cred(f"O{i}", 10 + i, f"m{i}") for i in range(1, 7)]
        credits.append(cred("O3", 13, "m3")); credits[-1]["event_id"] = ids.new_event_id(t + timedelta(seconds=31))   # duplicate credit for O3 (a new event)
        credits[4] = cred("O5", 1, "m5")                                                # wrong points for O5
        credits.append(cred("O99", 5, "m99"))                                           # credit with no order
        app.manifest(orders); loy.manifest(credits)
        assert app.send(orders)[0] == 200 and loy.send(credits)[0] == 200
        L = live_report(env.live(), grace_s=60)["loyalty"]
        assert L["orders_without_credit"] == 4 and L["points_owed"] == sum(10 + i for i in range(7, 11))
        assert L["duplicate_credits"] == 1 and L["points_over_credited"] == 13
        assert L["credits_without_order"] == 1 and L["points_mismatch"] == 1
    finally:
        env.close()


# ---------------- the mobile app's REAL JavaScript against the REAL gateway ----------------
def _app(mode, scenario, env=None, arg=""):
    import json, shutil, subprocess
    if shutil.which("node") is None:
        return env, None
    env = env or Env()
    out = subprocess.run(["node", str(Path(__file__).parent / "js_smoke.js"), mode, env.base if mode == "live" else "-", scenario, arg],
                         capture_output=True, text=True, timeout=90)
    line = [l for l in out.stdout.splitlines() if l.startswith("RESULT")]
    assert line, out.stdout + out.stderr
    return env, json.loads(line[0][7:])


def test_mobile_app_campaign_scenario_is_detected_by_sentinel():
    env, res = _app("live", "campaign")
    try:
        if res is None:
            return
        assert res["mode"] == "live" and res["outbox"] >= 30                     # 100 purchases against a quota of 58/min
        rep = live_report(env.live(), grace_s=60, window_s=1800, target=0.30, quotas={"mobile_app": 58})
        inc = next(i for i in rep["rec"]["incidents"] if i["cause_code"] == "RATE_LIMIT")
        e = inc["evidence"]
        assert inc["events"] == res["outbox"] and e["configured_quota"] == 58
        assert 100 <= e["peak_demand_per_min"] <= 110 and e["peak_vs_quota_pct"] >= 172   # history was backfilled: only the burst (plus a few app events) is demand
        k = rep["kpi"]
        assert k["status"] == "NOT_SAFE_TO_DECIDE" and k["reported"] < 0.30 < k["upper"]
        assert abs(k["exact_from_manifest"] - 100 / 240) < 1e-9 and k["lower"] <= k["exact_from_manifest"] <= k["upper"]
        r = rep["release"]
        assert r["status"] == "BLOCKED" and r["proven_phantom"] == res["outbox"] and r["truth_members"] == 140
    finally:
        env.close()


def test_mobile_app_drift_sink_and_loyalty_scenarios():
    for scn in ("drift", "sink", "loyalty"):
        env, res = _app("live", scn)
        try:
            if res is None:
                return
            rep = live_report(env.live(), grace_s=60)
            if scn == "drift":
                assert {"TYPE_CHANGE", "FIELD_RENAMED", "MISSING_REQUIRED"} <= set(rep["drift"].kind)
                assert len(rep["quarantine"]) == 22 and not rep["rec"]["incidents"]            # accepted by the gateway: only Sentinel sees it
            elif scn == "sink":
                assert any(i["cause_code"] == "SINK_DROP" for i in rep["rec"]["incidents"])
                assert rep["rec"]["summary"]["duplicated"] > 0
            else:
                L = rep["loyalty"]
                assert (L["orders_without_credit"], L["points_owed"], L["duplicate_credits"], L["points_over_credited"],
                        L["credits_without_order"], L["points_mismatch"]) == (4, 74, 1, 13, 1, 1)
        finally:
            env.close()


def test_mobile_app_campaign_wave_is_valid_under_the_contract_for_every_channel():
    for ch in ("email", "push", "sms", "in_app", "kiosk"):
        env, res = _app("live", "wave", arg=ch)
        try:
            if res is None:
                return
            rep = live_report(env.live(), grace_s=60)
            ev = rep["rec"]["events"]
            wave = ev[ev.source == "campaign_platform"]                                    # the app also sends its own in_app offer views at start-up
            assert len(wave) >= 50 and set(wave.channel) == {ch}, (ch, len(wave))
            assert len(rep["quarantine"]) == 0, (ch, rep["quarantine"][["event_type", "reason_code", "field", "detail"]].head())   # every attribute the app sends is allowed on that channel
            assert not any(i["cause_code"] in ("RATE_LIMIT",) for i in rep["rec"]["incidents"]), ch
            types = set(wave.event_type)
            assert {"campaign_audience_assigned", "campaign_message_delivered", "campaign_message_suppressed"} <= types, (ch, types)
        finally:
            env.close()


def test_mobile_app_simulator_mode_enforces_the_same_rules():
    _, res = _app("sim", "campaign", env=type("E", (), {"base": "-", "close": lambda s: None})())
    if res is None:
        return
    assert res["mode"] == "sim" and res["counts"]["429"] == res["outbox"] >= 30 and res["warehouse"] == res["delivered"] + res["backfilled"]
    _, res = _app("sim", "sink", env=type("E", (), {"base": "-", "close": lambda s: None})())
    assert res["kafka"] == 123 and res["replayed"] > 0 and res["manifest"] == 123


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
