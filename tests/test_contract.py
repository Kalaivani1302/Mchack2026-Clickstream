"""The event contract, its examples and the catalogue document stay consistent, and the channel rules do what the catalogue says."""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from sentinel import catalog, contract_builder as B, ids  # noqa: E402
from sentinel.schema import SchemaRegistry, validate_payload  # noqa: E402

C = json.loads((ROOT / "contracts" / "events.json").read_text())
REG = SchemaRegistry(C["events"])
errs = lambda et, p: sorted((i["kind"], i["field"]) for i in validate_payload(REG.current(et), p) if i["severity"] == "error")
base = dict(campaign_id="C1", message_id="M1")


def test_committed_files_match_the_builder_and_the_catalogue_is_current():
    assert json.loads(json.dumps(B.build())) == C
    assert json.loads(json.dumps(B.examples())) == json.loads((ROOT / "contracts" / "examples.json").read_text())
    assert catalog.build_markdown() == (ROOT / "docs" / "EVENT_CATALOG.md").read_text(), "run: python -m sentinel.catalog"


def test_inventory_is_what_the_catalogue_promises():
    assert len(C["events"]) == 19 and len(C["channels"]) == 12
    assert set(C["channels"]) == {"email", "push", "sms", "in_app", "web", "kiosk", "drive_thru", "menu_board", "social", "paid_media", "direct_mail", "messaging_app"}
    assert C["order_channels"] == ["in_app", "web", "kiosk", "pos", "drive_thru", "delivery_partner", "call_center"]
    camp = [e for e in C["events"] if e.startswith("campaign_")]
    assert len(camp) == 11 and all("channel" in C["events"][e]["required"] for e in C["events"] if e.startswith(("campaign_", "offer_")))
    assert set(C["sources"]) == {"mobile_app", "pos", "loyalty_platform", "campaign_platform"}


def test_every_example_is_valid_and_every_channel_has_one():
    ex = B.examples()
    assert {x["payload"]["channel"] for x in ex if x["event_type"] != "offer_redeemed"} == set(C["channels"])
    for x in ex:
        assert errs(x["event_type"], x["payload"]) == [], x
        assert not [i for i in validate_payload(REG.current(x["event_type"]), x["payload"]) if i["severity"] == "warn"], x     # no unregistered attributes either


def test_channel_rules_are_consistent():
    for et, sc in C["events"].items():
        for ch, r in sc.get("channel_rules", {}).items():
            assert set(r["required"]) <= set(r["allowed"]), (et, ch)
            assert set(r["allowed"]) <= set(sc["properties"]), (et, ch)
            assert ch in sc["properties"]["channel"]["enum"], (et, ch)
            for a, vals in r["values"].items():
                assert set(vals) <= set(sc["properties"][a]["enum"]), (et, ch, a)       # a channel may only narrow a value list, never widen it


def test_channel_rules_reject_what_does_not_belong():
    s, f = "campaign_message_sent", "campaign_message_failed"
    assert errs(s, {**base, "channel": "email", "push_provider": "apns"}) == [("CHANNEL_MISMATCH", "push_provider")]       # an attribute of another channel
    assert errs(s, {**base, "channel": "fax"}) == [("ENUM_VIOLATION", "channel")]                                          # not a channel
    assert errs(s, {**base, "channel": "kiosk"}) == [("ENUM_VIOLATION", "channel")]                                        # a real channel, but kiosks have no "sent"
    assert errs(s, {**base, "channel": "push"}) == [("MISSING_REQUIRED", "push_platform")]                                  # channel-mandatory attribute
    assert errs(f, {**base, "channel": "email"}) == [("MISSING_REQUIRED", "bounce_type")]
    assert errs(f, {**base, "channel": "sms", "failure_reason": "token_invalid"}) == [("ENUM_VIOLATION", "failure_reason")]  # a push reason on SMS
    assert errs(f, {**base, "channel": "sms", "failure_reason": "invalid_number"}) == []
    assert errs("campaign_message_clicked", {**base, "channel": "email"}) == [("MISSING_REQUIRED", "link_id")]
    assert errs("campaign_message_unsubscribed", {"campaign_id": "C1", "channel": "sms", "unsubscribe_method": "link", "unsubscribe_scope": "all_marketing"}) \
        == [("ENUM_VIOLATION", "unsubscribe_method")]                                                                       # "link" is an email control, not SMS
    assert errs("campaign_message_unsubscribed", {"campaign_id": "C1", "channel": "sms", "unsubscribe_scope": "all_marketing"}) == [("MISSING_REQUIRED", "unsubscribe_method")]
    assert errs("campaign_message_suppressed", {"campaign_id": "C1", "channel": "sms", "suppression_reason": "because"}) == [("ENUM_VIOLATION", "suppression_reason")]


def test_order_and_offer_channels_use_the_ordering_values():
    o = dict(order_id="O1", order_total=5.0, currency="USD", store_id="S1", app_version="v", device_id="d")
    assert errs("order_completed", {**o, "channel": "drive_thru"}) == []
    assert errs("order_completed", {**o, "channel": "app"}) == [("ENUM_VIOLATION", "channel")]                              # old value, now in_app
    assert errs("order_completed", {**o, "channel": "in_app", "attributed_channel": "email", "campaign_id": "C1", "message_id": "M1"}) == []
    assert errs("order_completed", {**o, "channel": "in_app", "attributed_channel": "pos"}) == [("ENUM_VIOLATION", "attributed_channel")]
    assert errs("offer_redeemed", dict(offer_id="X", campaign_id="C", channel="pos", order_id="O1", discount_type="percent", discount_amount=1.5)) == []


def test_event_ids():
    from datetime import datetime, timezone
    t = datetime(2026, 12, 16, 13, 30, tzinfo=timezone.utc)
    i = ids.new_event_id(t)
    assert len(i) == 16 and i.isdigit() and i[0] != "0" and ids.created_at(i) == t
    assert ids.is_valid(i) and not ids.is_valid(int(i)) and not ids.is_valid(i[:15]) and not ids.is_valid("0" + i[1:])      # numbers and short ids are rejected
    assert ids.new_event_id(t, shard=7, seq=42).endswith("0070042")
    assert len({ids.new_event_id(t, shard=s, seq=q) for s in range(10) for q in range(100)}) == 1000                          # sharded ids cannot collide
    assert 0.04 < ids.collision_probability(1000) < 0.06 and ids.collision_probability(100) < 0.001
    assert all(ids.is_valid(ids.new_event_id(datetime(y, 6, 1, tzinfo=timezone.utc))) for y in (2026, 2035, 2053))
    try:
        ids.new_event_id(datetime(2025, 12, 31, tzinfo=timezone.utc))
        raise AssertionError("an event before the epoch must be rejected")
    except ValueError:
        pass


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
