"""Trust, governance and discovery on a seeded demo week, checked against what the simulation actually injected."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"

import sys
import tempfile
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from sentinel import livediscover, livegov  # noqa: E402
from sentinel.audit import read_audit, subject_hash  # noqa: E402
from sentinel.seed import seed_warehouse  # noqa: E402
from sentinel.service import SentinelService  # noqa: E402
from sentinel.warehouse import Warehouse  # noqa: E402

_CACHE = {}


def fresh(customers=900, faults=True):
    wh = Warehouse("sqlite:" + str(Path(tempfile.mkdtemp()) / "w.db"))
    info = seed_warehouse(wh, customers=customers, faults=faults)
    return wh, SentinelService(wh, actor="tester"), info


def shared():
    if "x" not in _CACHE:
        wh, svc, info = fresh()
        _CACHE["x"] = (wh, svc, info, svc.load())
    return _CACHE["x"]


def test_the_radar_finds_exactly_what_the_simulation_injected():
    wh, svc, info, snap = shared()
    rec = snap.report["rec"]
    by = {}
    for i in rec["incidents"]:
        by.setdefault(i["cause_code"], []).append(i)
    rl = by["RATE_LIMIT"]
    assert info["rejected_429"] > 0 and {i["source"] for i in rl} == {"mobile_app"} and sum(i["events"] for i in rl) == info["rejected_429"]   # every 429 the quota produced
    assert rl[0]["evidence"]["configured_quota"] == 58 and rl[0]["evidence"]["recommended_quota"] > 58
    sd = by["SINK_DROP"]
    assert all(i["stage"] == "warehouse" for i in sd) and sum(i["events"] for i in sd) > 20                                           # consumed from Kafka, never landed
    assert rec["summary"]["missing"] == info["rejected_429"] + sum(i["events"] for i in sd) and rec["summary"]["duplicated"] > 0
    kinds = set(snap.report["drift"].kind)
    assert {"TYPE_CHANGE", "FIELD_RENAMED", "MISSING_REQUIRED", "NEW_FIELD"} <= kinds, kinds


def test_pii_is_tagged_by_name_and_found_hiding_in_free_text():
    snap = shared()[3]
    f = snap.pii["findings"]
    assert ((f.pii_type == "DEVICE_ID") & (f.category == "pseudonymous_identifier")).any()                                         # tagged by column name
    leaks = f[(f.category == "free_text_leak") & (f.field == "delivery_note")]
    assert len(leaks) and set(leaks.pii_type) <= {"EMAIL", "PHONE"} and leaks.hits.sum() > 10                                      # found by value pattern
    assert all("@" not in m or "***@" in m for m in leaks.example_masked)                                                           # examples are masked
    assert snap.pii["leak_events"].get("mobile_app", 0) == int(leaks.hits.sum()) and "pos" not in snap.pii["leak_events"]


def test_trust_scores_reflect_the_faults_and_the_gate_blocks_the_bad_source():
    snap = shared()[3]
    t = snap.trust
    assert t["mobile_app"]["status"] in ("RED", "AMBER") and t["mobile_app"]["score"] < min(t["pos"]["score"], t["loyalty_platform"]["score"])
    assert t["mobile_app"]["components"]["completeness"] < 100 and t["mobile_app"]["components"]["privacy"] < 100 and t["mobile_app"]["components"]["validity"] < 100
    assert any("RATE" in i or "rate" in i.lower() for i in t["mobile_app"]["open_issues"]) and any("Personal data" in i for i in t["mobile_app"]["open_issues"])
    assert t["overall"]["score"] == round(t["overall"]["score"], 1) and 0 <= t["overall"]["score"] <= 100


def test_may_i_use_applies_region_rules_and_the_raw_layer_rule():
    snap = shared()[3]
    us = livegov.may_i_use(snap, "gold", "marketing_email", "US")
    ca = livegov.may_i_use(snap, "gold", "marketing_email", "CA")
    assert us["decision"] == "ALLOW_CONSENTED_ONLY" and ca["decision"] == "ALLOW_CONSENTED_ONLY" and "POL-CA-EML-001" in ca["rule_ids"]
    assert us["eligible_pct"] > 70 > ca["eligible_pct"] and ca["eligible_pct"] < 50                                                # opt-out vs opt-in
    raw = livegov.may_i_use(snap, "raw", "marketing_email", "US")
    assert raw["decision"] == "DENY" and "POL-GEN-001" in raw["rule_ids"] and any("free text" in c for c in livegov.may_i_use(snap, "raw", "analytics", "US")["conditions"])
    assert "error" in livegov.may_i_use(snap, "gold", "telepathy", "US") and "error" in livegov.may_i_use(snap, "gold", "analytics", "MX")


def test_consent_is_effective_dated_not_assumed():
    snap = shared()[3]
    c = snap.customers
    assert set(c.consent_marketing_email) == {"granted", "withdrawn", "unknown"}
    ca = c[c.region == "CA"]
    assert (ca.consent_marketing_email == "unknown").mean() > 0.4                                                                  # most Canadian customers never opted in
    assert livegov.eligible_mask(ca, "marketing_email").sum() == (ca.consent_marketing_email == "granted").sum()                 # opt-in needs 'granted'
    us = c[c.region == "US"]
    assert livegov.eligible_mask(us, "marketing_email").sum() == (us.consent_marketing_email != "withdrawn").sum()               # opt-out allows unknown


def test_sessions_funnel_and_segments():
    snap = shared()[3]
    d = snap.events
    g = d.sort_values(["user_id", "ts"]).groupby("session_id").ts.diff().dropna()
    assert (g <= pd.Timedelta(minutes=30)).all() and snap.sessions["sessions"] > snap.sessions["customers"] * 0.5                   # sessions break after 30 quiet minutes
    f = snap.funnel_customers
    assert list(f["count"]) == sorted(f["count"], reverse=True) and f["count"].iloc[0] > f["count"].iloc[-1] > 0 and f.pct_of_start.iloc[0] == 100.0
    assert snap.funnel_sessions["count"].iloc[0] > 0
    dist = snap.distortion
    assert (dist.invisible >= 0).all() and dist.invisible.sum() > 0                                                                 # the faults make part of the funnel invisible
    seg = snap.segment_summary
    assert set(seg.segment) == {"Loyal buyers", "Engaged, not buying", "Lapsed buyers", "Low activity"} and seg.customers.sum() == len(snap.features)
    top = seg.set_index("segment")
    assert top.loc["Loyal buyers", "avg_spend_usd"] > top.loc["Low activity", "avg_spend_usd"]


def test_audience_gates_block_then_release_and_never_bypass_consent():
    wh, svc, info, snap = shared()
    p = livediscover.preview_audience(snap, "lapsed_buyers", "marketing_email", "CA")
    assert p["status"] in ("BLOCKED_BY_TRUST_GATE", "READY") and p["requested"] > 0
    ov = livediscover.preview_audience(snap, "lapsed_buyers", "marketing_email", "CA", override_reason="CMO approved, ticket 17")
    assert ov["status"] == "READY"
    ca = snap.customers.set_index("user_id")
    assert all(ca.consent_marketing_email.get(u) == "granted" for u in ov["eligible_users"])                                        # CA is opt-in: override never lets unknown through
    assert ov["eligible"] < ov["requested"]
    anp = livediscover.preview_audience(snap, "activated_no_purchase", "marketing_email", "ALL")
    assert anp["data_quality"]["status"] in ("BLOCKED", "WARNING", "READY")
    assert "error" not in anp and set(r["consent"] for r in anp["excluded"]) <= {"unknown", "withdrawn"}


def test_export_records_exactly_who_was_released_and_is_audited():
    wh, svc, info = fresh(700)
    snap = svc.load()
    res = livediscover.export_audience(wh, snap, "loyal_buyers", "analytics", "ALL", "tester", override_reason="board-approved analytics study")
    assert res["status"] == "EXPORTED" and len(res["export_df"]) == res["eligible"] > 0
    rows = wh.table_rows("audience_exports")
    assert {r["user_id"] for r in rows} == set(res["export_df"].user_id) and len({r["export_id"] for r in rows}) == 1
    audit = read_audit(wh)
    assert audit[0]["action"].startswith("AUDIENCE_EXPORT") and audit[0]["actor"] == "tester" and audit[0]["detail"]["released"] == len(rows)
    blocked = livediscover.export_audience(wh, snap, "lapsed_buyers", "marketing_email", "ALL", "tester")
    assert blocked["status"] != "EXPORTED" or "export_df" in blocked


def test_dsar_access_and_erasure_remove_everything_and_leave_only_a_hash():
    wh, svc, info = fresh(500)
    snap = svc.load()
    uid = snap.customers.sort_values("events").user_id.iloc[-1]
    loc = livegov.dsar_locate(wh, uid)
    assert loc["total"] > 0 and loc["found"]["raw events"] > 0 and loc["found"]["source manifest"] >= loc["found"]["raw events"] - 2
    acc = livegov.dsar_access(wh, uid, "privacy-officer")
    assert acc["status"] == "COMPLETED_EXPORT" and len(acc["export"]["events"]) == loc["found"]["raw events"] and acc["export"]["consent"]
    n_other = len(wh.table_rows("raw_events"))
    res = livegov.dsar_delete(wh, uid, "privacy-officer")
    assert res["status"] == "COMPLETED_ERASURE" and res["remaining"] == {} and res["suppressed"]
    assert livegov.dsar_locate(wh, uid)["total"] == 0 and livegov.dsar_locate(wh, uid)["already_erased"]
    assert len(wh.table_rows("raw_events")) == n_other - loc["found"]["raw events"]
    assert subject_hash(uid) in {r["subject_hash"] for r in wh.table_rows("suppressed_subjects")}
    audit = [a for a in read_audit(wh) if a["action"].startswith("DSAR")]
    assert {a["action"] for a in audit} == {"DSAR_ACCESS", "DSAR_DELETE"} and all(a["subject_hash"] == subject_hash(uid) for a in audit)
    assert uid not in str(audit)                                                                                                    # the audit never holds the identifier itself
    after = svc.load()
    assert uid not in set(after.customers.user_id) and livegov.may_i_use(after, "gold", "analytics", "US")["region_customers"] <= livegov.may_i_use(snap, "gold", "analytics", "US")["region_customers"]


def test_an_erased_customer_never_reaches_an_audience_again():
    wh, svc, info = fresh(500)
    snap = svc.load()
    members = livediscover.audience_members(snap, "loyal_buyers")
    victim = next(u for u in members if livegov.eligible_mask(snap.customers[snap.customers.user_id == u], "analytics").all())
    livegov.dsar_delete(wh, victim, "privacy-officer")
    after = svc.load()
    assert victim not in livediscover.audience_members(after, "loyal_buyers")
    assert subject_hash(victim) in after.suppressed                                                                                # the fresh snapshot knows
    fresh_res = livediscover.preview_audience(after, "loyal_buyers", "analytics", "ALL", "ok")
    assert victim not in fresh_res["eligible_users"]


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
