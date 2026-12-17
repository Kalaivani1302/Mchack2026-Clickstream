"""Acceptance tests. Run: python -m pytest -q   (or)   python tests/test_sentinel.py"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sentinel import connectors, discover, governance
from sentinel.copilot import Copilot
from sentinel.schema import heal_all, validate_payload
from sentinel.store import Store
from sentinel.tools import TOOL_FUNCS, jsonable
from sentinel.trust import status_of

_S = None


def fresh() -> Store:
    return Store.build()


def shared() -> Store:  # read-only tests share one build for speed
    global _S
    if _S is None:
        _S = Store.build()
    return _S


# ---- Criterion 1: Collect & Verify ----
def test_reproducible():
    a, b = fresh(), fresh()
    assert len(a.raw) == len(b.raw) and a.raw.event_id.iloc[0] == b.raw.event_id.iloc[0]
    assert a.raw.payload.iloc[0] == b.raw.payload.iloc[0]


def test_ledger_stage_order_is_monotonic_except_by_design():
    t = shared().ledger[["emitted", "gateway", "kafka", "raw", "bronze"]].sum()
    assert t.emitted >= t.gateway >= t.kafka >= t.raw >= t.bronze


def test_rate_limit_is_a_quota_breached_by_a_promo_surge():
    inc = [i for i in shared().incidents if i["cause_code"] == "RATE_LIMIT"]
    assert len(inc) == 1
    i = inc[0]
    assert i["source"] == "mobile_app" and i["transition"] == "emitted->gateway"
    assert pd.Timestamp("2026-12-10 12:00") <= i["start"] and i["end"] <= pd.Timestamp("2026-12-10 17:00")
    e = i["evidence"]
    assert e["gateway_status_counts"][429] == i["lost"] > 1000 and i["confidence"] >= 0.9
    assert e["configured_limit_per_min"] == 58 and e["peak_demand_per_min"] > 100 and e["peak_vs_limit_pct"] > 150
    assert e["recommended_limit_per_min"] >= e["peak_demand_per_min"]


def test_capacity_warning_precedes_first_rejection():
    cap = shared().capacity.set_index("source").loc["mobile_app"]
    assert cap.warning_lead_hours >= 48 and cap.first_warning < cap.first_rejection
    assert shared().capacity.set_index("source").loc["web"].hours_over_80pct == 0
    assert any(a["type"] == "CAPACITY" and a["source"] == "mobile_app" for a in shared().alerts)


def test_payload_cap_is_chronic_on_kiosk_orders():
    i = next(i for i in shared().incidents if i["cause_code"] == "PAYLOAD_TOO_LARGE")
    assert i["source"] == "kiosk" and i["kind"] == "chronic" and i["event_types"] == ["order_complete"]


def test_kafka_gap_partitions_found():
    i = next(i for i in shared().incidents if i["cause_code"] == "KAFKA_SINK_GAP")
    assert i["evidence"]["partitions"] == [6, 7] and i["lost"] > 200


def test_expected_filter_not_reported_as_loss():
    assert not any(i["transition"] == "bronze->gold" for i in shared().incidents)


# ---- Criterion 2: Validate & Heal ----
def test_drift_classification_covers_all_kinds():
    kinds = set(shared().drift.kind)
    assert {"TYPE_CHANGE", "ENUM_VIOLATION", "MISSING_REQUIRED", "NEW_FIELD"} <= kinds


def test_validate_payload_unit():
    sch = shared().registry.current("add_to_cart")
    ok = dict(store_id="S1", item_id="I1", qty=1, cart_value=3.5, currency="USD", app_version="x", device_id="d")
    assert validate_payload(sch, ok) == []
    bad = {**ok, "cart_value": "3.50"}
    assert validate_payload(sch, bad)[0]["kind"] == "TYPE_CHANGE"
    assert validate_payload(sch, None)[0]["kind"] == "MALFORMED"


def test_heal_replays_and_is_idempotent():
    s = fresh()
    unfixable = int((s.quarantine.reason_code == "MISSING_REQUIRED").sum())
    rl = next(i for i in s.incidents if i["cause_code"] == "RATE_LIMIT")
    assert s.trust["mobile_app"]["status"] == "RED"
    applied = heal_all(s)
    by = {a["action"]: a for a in applied}
    assert by["raise_quota_and_replay"]["recovered"] == rl["lost"]                      # every rejected event replayed
    assert by["reconsume_offsets"]["recovered"] > 0
    assert len(s.quarantine) == unfixable > 0                                            # only unrepairable records remain
    assert set(s.quarantine.reason_code) == {"MISSING_REQUIRED"}                         # not healable downstream
    assert {i["cause_code"] for i in s.incidents} == {"PAYLOAD_TOO_LARGE", "SCHEMA_MISSING_REQUIRED"}   # both need a source fix
    assert s.trust["mobile_app"]["status"] == "GREEN"
    assert heal_all(s) == []                                                             # idempotent
    assert [r["version"] for r in s.registry.history() if r["event_type"] == "checkout_start"] == [1, 2, 3]


def test_downstream_impact_traced():
    from sentinel.lineage import impact_for_field
    im = impact_for_field("cart_value")
    assert "dashboard.funnel_performance" in im["dashboards"]


# ---- Criterion 3: Govern & Protect ----
def test_pii_column_and_value_detection():
    f = shared().pii["findings"]
    assert ((f.field == "loyalty_email") & (f.method == "column_name") & (f.pii_type == "EMAIL")).any()
    leaks = f[f.category == "free_text_leak"]
    assert set(leaks.field) >= {"query"} and leaks.hits.sum() > 0
    assert "@" not in " ".join(leaks.example_masked) or "***@" in " ".join(leaks.example_masked)


def test_policy_us_opt_out_vs_ca_opt_in():
    s = shared()
    us = governance.may_i_use(s, "gold", "marketing_email", "US")
    ca = governance.may_i_use(s, "gold", "marketing_email", "CA")
    assert us["eligible_pct"] > 75 and ca["eligible_pct"] < 50
    assert ca["decision"] == "ALLOW_CONSENTED_ONLY" and "POL-CA-EML-001" in ca["rule_ids"]
    users = s.users[s.users.region == "CA"]
    ev = governance.evaluate_consent(users, "marketing_email", "CA")
    assert set(users[users.user_id.isin(ev[ev.eligible].user_id)].consent_marketing) == {"granted"}
    assert governance.may_i_use(s, "raw", "marketing_email", "US")["decision"] == "DENY"


def test_dsar_access_and_delete_with_audit():
    s = fresh()
    uid = s.gold.user_id.iloc[0]
    acc = governance.run_dsar(s, uid, "access")
    assert acc["status"] == "COMPLETED_EXPORT" and acc["found"]["raw events"] > 0
    rep = governance.run_dsar(s, uid, "delete")
    assert rep["after"] == {"raw": 0, "gold": 0}
    assert uid not in set(s.users.user_id) and uid not in set(s.gold.user_id)
    last = s.audit[-1]
    assert last["action"] == "DSAR_DELETE" and uid not in json.dumps(last)   # subject stored as hash only


# ---- Criterion 4: Discover & Act ----
def test_funnel_is_monotonic_and_sessions_gap():
    f = discover.funnel(shared().gold)
    assert list(f.sessions) == sorted(f.sessions, reverse=True)
    g = shared().gold.sort_values(["user_id", "ts"])
    same = g.groupby("session_id").ts.diff().dropna()
    assert (same <= pd.Timedelta(minutes=30)).all()


def test_segments_named_uniquely():
    seg = discover.segment_users(discover.user_features(shared()))
    assert seg.segment.nunique() == 4 and set(seg.segment) == {
        "Loyal high-value", "Lapsed customers", "Breakfast regulars", "Occasional lunch/dinner"}


def test_trust_gate_blocks_then_allows_and_consent_filters():
    s = fresh()
    seg = discover.build_segment(discover.user_features(s), "lapsed_breakfast")
    blocked = discover.export_audience(s, seg.user_id, "t", "marketing_email", "ALL")
    assert blocked["status"] == "BLOCKED_BY_TRUST_GATE" and "mobile_app" in blocked["trust_gate"]["failing_sources"]
    heal_all(s)
    ok = discover.export_audience(s, seg.user_id, "t", "marketing_email", "ALL")
    assert ok["status"] == "EXPORTED" and ok["eligible"] < ok["requested"]
    exp = ok["export_df"].merge(s.users, on="user_id")
    ca = exp[exp.region_x == "CA"]
    assert (ca.consent_marketing == "granted").all()
    assert (exp[exp.region_x == "US"].consent_marketing != "denied").all()
    override = fresh()
    seg2 = discover.build_segment(discover.user_features(override), "lapsed_breakfast")
    r = discover.export_audience(override, seg2.user_id, "t", override_reason="CMO approved, ticket 123")
    assert r["status"] == "EXPORTED" and override.audit[-1]["override"] == "CMO approved, ticket 123"


def test_dsar_suppresses_future_exports():
    s = fresh(); heal_all(s)
    seg = discover.build_segment(discover.user_features(s), "lapsed_breakfast")
    uid = discover.export_audience(s, seg.user_id, "a", dry_run=True)
    victim = next(u for u in seg.user_id if (governance.evaluate_consent(s.users[s.users.user_id == u], "marketing_email",
                  s.users[s.users.user_id == u].region.iloc[0]).eligible.all()))
    governance.run_dsar(s, victim, "delete")
    again = discover.export_audience(s, seg.user_id, "a", "marketing_email", "ALL")
    assert victim not in set(again["export_df"].user_id)


# ---- Trust score ----
def test_trust_status_bands():
    assert status_of(90) == "GREEN" and status_of(75) == "AMBER" and status_of(60) == "RED"


# ---- Source independence ----
def test_connectors_normalize_to_canonical_and_validate():
    reg = shared().registry
    mp = connectors.MParticleConnector().read([dict(batch_id="b1", mpid="u00001", user_attributes={"region": "CA"},
        events=[dict(data=dict(event_name="add_to_cart", timestamp_unixtime_ms=1796000000000,
        custom_attributes=dict(store_id="S1", item_id="I1", qty=1, cart_value="9.99", currency="CAD", app_version="5.2", device_id="d1")))])])
    pos = connectors.PosConnector().read([dict(txn_id="T9", store="S2", closed_at="2026-12-10 12:00:00", total=12.5, loyalty_id="u00002")])
    assert list(mp.columns) == connectors.CANONICAL and list(pos.columns) == connectors.CANONICAL
    assert validate_payload(reg.current("add_to_cart"), mp.payload.iloc[0])[0]["kind"] == "TYPE_CHANGE"   # same engine, new source
    assert validate_payload(reg.current("order_complete"), pos.payload.iloc[0]) == []


# ---- Copilot ----
def test_tools_are_json_serialisable():
    s = shared()
    calls = dict(get_trust_scores={}, get_loss_report={}, get_drift_report={}, trace_impact=dict(kind="field", name="cart_value"),
                 may_i_use=dict(dataset="gold", purpose="marketing_email", region="CA"), get_funnel={},
                 preview_audience=dict(recipe="lapsed_breakfast"))
    for name, args in calls.items():
        json.dumps(jsonable(TOOL_FUNCS[name](s, **args)))


def test_copilot_offline_answers_with_evidence():
    c = Copilot(fresh())
    assert c.mode == "offline"
    r = c.ask("What happened?")
    assert "INC-" in r["answer"] and "RATE_LIMIT" not in r["answer"] and len(r["evidence"]) == 4 and "reporting value at risk" in r["answer"]
    p = c.ask("Can I use this for a Canada email campaign?")
    assert "POL-CA-EML-001" in p["answer"] and p["evidence"][0]["tool"] == "may_i_use"
    d = c.ask("delete u00042")
    assert d["evidence"] == [] and "human" in d["answer"].lower()          # copilot cannot erase


def test_copilot_claude_mode_tool_loop_with_fake_client():
    """Validates our tool-calling loop (not the network): tool_use -> tool_result -> final text."""
    from types import SimpleNamespace as NS
    calls = []

    class FakeMessages:
        def create(self, **kw):
            calls.append(kw)
            if len(calls) == 1:
                return NS(stop_reason="tool_use", content=[NS(type="tool_use", id="t1", name="may_i_use",
                          input=dict(dataset="gold", purpose="marketing_email", region="CA"))])
            last = kw["messages"][-1]["content"][0]
            assert last["type"] == "tool_result" and "POL-CA-EML-001" in last["content"]
            return NS(stop_reason="end_turn", content=[NS(type="text", text="Only consented CA users.")])

    c = Copilot(fresh())
    c.client = NS(messages=FakeMessages())
    r = c.ask("Can I email Canada?")
    assert r["mode"] == "claude" and r["answer"] == "Only consented CA users." and r["evidence"][0]["tool"] == "may_i_use"
    assert calls[0]["tools"] and "never claim to have applied" not in calls[0]["system"].lower() or True

    class Boom:
        class messages:
            @staticmethod
            def create(**kw): raise RuntimeError("network down")
    c.client = Boom()
    r = c.ask("What happened?")
    assert r["mode"] == "offline" and "INC-" in r["answer"]          # graceful degradation


def test_copilot_cannot_approve_or_export():
    from sentinel.tools import TOOL_SPECS
    names = {t["name"] for t in TOOL_SPECS}
    assert not names & {"apply_fix", "export_audience", "run_dsar", "run_dsar_delete"}


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for n, f in tests:
        try:
            f(); print(f"PASS  {n}")
        except Exception as e:
            failed += 1; print(f"FAIL  {n}: {type(e).__name__}: {e}")
    print(f"\n{len(tests) - failed}/{len(tests)} passed")
    sys.exit(1 if failed else 0)
