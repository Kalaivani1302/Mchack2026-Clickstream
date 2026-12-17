"""The data generators that the control tower's "Generate data" panel uses, run against a real gateway."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"

import sys
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT)); sys.path.insert(0, str(ROOT / "tests"))
from sentinel import traffic  # noqa: E402
from sentinel.live import LiveStore, live_report  # noqa: E402
from test_live import Env  # noqa: E402


def rep(env, **kw):
    return live_report(env.live(), grace_s=60, window_s=1800, target=0.30, **kw)


def test_the_rate_limit_story_can_be_generated_detected_and_repaired_from_python():
    env = Env(quota=58)
    try:
        out = traffic.rate_limit_story(env.base)
        assert out["orders"] == 100 and out["customers"] == 240 and out["accepted"] <= 2 * 58 and out["rejected"] >= 30
        r = rep(env, quotas={"mobile_app": 58})
        inc = next(i for i in r["rec"]["incidents"] if i["cause_code"] == "RATE_LIMIT")
        assert inc["events"] == out["rejected"] and r["kpi"]["status"] == "NOT_SAFE_TO_DECIDE" and r["release"]["status"] == "BLOCKED"
        fix = traffic.replay(env.base, out["outbox"], raise_quota_to=inc["evidence"]["recommended_quota"])
        assert fix["still_rejected"] == 0 and fix["replayed"] == out["rejected"]
        r = rep(env)
        assert r["rec"]["summary"]["missing"] == 0 and r["kpi"]["status"] == "SAFE_PASS"
    finally:
        env.close()


def test_the_other_scenarios_produce_what_they_promise():
    env = Env()
    try:
        assert traffic.contract_break(env.base)["accepted"] == 22                              # the gateway cannot see the problem...
        r = rep(env)
        assert {"TYPE_CHANGE", "FIELD_RENAMED", "MISSING_REQUIRED"} <= set(r["drift"].kind) and len(r["quarantine"]) == 22   # ...Sentinel can
        env2 = Env()
        try:
            assert traffic.loyalty_mismatch(env2.base)["rejected"] == 0
            L = rep(env2)["loyalty"]
            assert (L["orders_without_credit"], L["points_owed"], L["duplicate_credits"], L["credits_without_order"], L["points_mismatch"]) == (4, 74, 1, 1, 1)
        finally:
            env2.close()
    finally:
        env.close()


def test_every_campaign_channel_wave_is_valid_under_the_contract():
    for ch in traffic.WAVE:
        env = Env()
        try:
            out = traffic.campaign_wave(env.base, ch, 25)
            assert out["rejected"] == 0 and out["events"] >= 50
            r = rep(env)
            assert len(r["quarantine"]) == 0, (ch, r["quarantine"][["event_type", "reason_code", "field"]].head())
            assert set(r["rec"]["events"].channel) == {ch}
        finally:
            env.close()


def test_admin_actions_are_refused_without_the_token_and_say_so():
    import tempfile
    from gateway.server import make_server
    srv, gw = make_server("127.0.0.1", 0, tempfile.mkdtemp(), admin_token="tok")
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{srv.server_address[1]}"
    try:
        try:
            traffic.rate_limit_story(base)                                                      # no token
            raise AssertionError("must refuse")
        except traffic.AdminRequired as e:
            assert "admin token" in str(e)
        assert traffic.set_faults(base, "tok", 10, 5)["faults"]["sink_drop_pct"] == 10.0 and traffic.reset(base, "tok")["reset"] is True
    finally:
        srv.shutdown()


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
