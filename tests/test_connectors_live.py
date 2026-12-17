"""Any source in: foreign payloads are normalised by a connector, accepted by the gateway, carried through Kafka and the loader, and judged by Sentinel."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"

import json
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT)); sys.path.insert(0, str(ROOT / "tests"))
from sentinel import adapters, ids  # noqa: E402
from sentinel.live import live_report  # noqa: E402
from test_pipeline_e2e import Pipe  # noqa: E402


def post(base, path, doc, key):
    req = urllib.request.Request(base + path, data=json.dumps(doc).encode(), method="POST", headers={"Content-Type": "application/json", "X-Api-Key": key})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def n_msgs(broker, topic):
    return sum(len(v) for v in broker.log.get(topic, {}).values())                                             # log[topic] is {partition: [messages]}


def receipts(n=6):
    t = datetime.now(timezone.utc) - timedelta(minutes=20)
    return {"receipts": [dict(receipt_no=f"R{1000 + i}", closed_at=(t + timedelta(minutes=i)).isoformat(), loyalty_ref=f"c{i:05d}", country="CAN" if i % 2 else "USA",
                              store=f"S{i:03d}", total=10.5 + i, currency="CAD" if i % 2 else "USD", terminal=f"T{i}") for i in range(n)]}


def test_a_stable_id_is_valid_repeatable_and_never_starts_with_zero():
    seen = {adapters.stable_id("pos", f"R{i}") for i in range(5000)}
    assert len(seen) == 5000 and all(ids.is_valid(x) for x in seen) and adapters.stable_id("pos", "R1") == adapters.stable_id("pos", "R1") != adapters.stable_id("loyalty", "R1")


def test_a_pos_feed_flows_through_the_whole_pipeline_and_a_retry_is_a_replay():
    p = Pipe()
    try:
        batch = receipts()                                                                                         # a retry resends the SAME receipts
        st, out = post(p.base, "/v1/connect/pos_receipts", batch, "demo-pos-key")
        assert st == 200 and out["normalized"] == 6 and out["accepted"] == 6 and out["rejected"] == [] and out["connector"] == "pos_receipts"
        st, again = post(p.base, "/v1/connect/pos_receipts", batch, "demo-pos-key")
        assert st == 200 and again["accepted"] == 0 and all(r["result"] == "duplicate_ignored" for r in again["results"])
        assert n_msgs(p.broker, "clickstream-ingestion") == 6 and n_msgs(p.broker, "clickstream-manifest") == 12   # events are deduplicated; the manifest is append-only evidence
        p.sync()
        s = p.store.summary
        assert (s["manifest"], s["raw_events"], s["kafka_log"]) == (6, 6, 6)                                      # written to Kafka once, not twice
        rep = live_report(p.store, grace_s=60, window_s=1800, target=0.3)
        assert rep["rec"]["summary"]["expected"] == 6 and rep["rec"]["summary"]["landed"] == 6 and rep["rec"]["summary"]["missing"] == 0
        assert len(rep["quarantine"]) == 0                                                                         # the normalised events satisfy the contract
        w = p.store.st["warehouse"]
        ca = w[w.user_id == "c00001"].iloc[0]
        assert ca.region == "CA" and ca.payload["currency"] == "CAD" and ca.payload["channel"] == "pos" and ca.payload["order_id"] == "R1001" and ca.payload["order_total"] == 11.5
    finally:
        p.close()


def test_a_cdp_batch_maps_event_names_and_a_bad_record_is_reported_not_fatal():
    p = Pipe()
    try:
        t = datetime.now(timezone.utc) - timedelta(minutes=15)
        ms = lambda k: int((t + timedelta(minutes=k)).timestamp() * 1000)
        batch = {"events": [dict(event_name="Offer Activated", timestamp_unixtime_ms=ms(0), mpid="c00001", region="US", event_guid="g1", custom_attributes=dict(offer_id="OFF-A", campaign_id="CMP-1", channel="in_app")),
                            dict(event_name="Offer Viewed", timestamp_unixtime_ms=ms(1), mpid="c00002", region="CA", event_guid="g2", custom_attributes=dict(offer_id="OFF-A", campaign_id="CMP-1", channel="in_app")),
                            dict(event_name="Gift Card Purchased", timestamp_unixtime_ms=ms(2), mpid="c00003", event_guid="g3", custom_attributes={}),
                            dict(event_name="Offer Viewed", timestamp_unixtime_ms=ms(3), mpid=None, event_guid="g4", custom_attributes={})]}
        st, out = post(p.base, "/v1/connect/cdp_batch", batch, "demo-mobile-key")
        assert st == 200 and out["normalized"] == 2 and out["accepted"] == 2
        reasons = {r["index"]: r["reason"] for r in out["rejected"]}
        assert "unmapped event type" in reasons[2] and "no customer reference" in reasons[3]                      # each bad record says why
        p.sync()
        assert len(p.store.bronze) == 2 and len(p.store.quarantine) == 0
    finally:
        p.close()


def test_the_gateway_refuses_the_wrong_key_an_unknown_connector_and_junk():
    p = Pipe()
    try:
        assert post(p.base, "/v1/connect/pos_receipts", receipts(), "demo-mobile-key")[0] == 403                  # a mobile key cannot speak for the POS
        st, out = post(p.base, "/v1/connect/telepathy", {}, "demo-pos-key")
        assert st == 404 and "pos_receipts" in out["available"]
        assert post(p.base, "/v1/connect/pos_receipts", {"receipts": [dict(receipt_no="x")]}, "demo-pos-key")[0] == 400
        req = urllib.request.Request(p.base + "/v1/connect/pos_receipts", data=b"{nope", method="POST", headers={"X-Api-Key": "demo-pos-key"})
        try:
            urllib.request.urlopen(req)
            raise AssertionError("junk must be refused")
        except urllib.error.HTTPError as e:
            assert e.code == 400
    finally:
        p.close()


def test_a_new_source_is_a_config_not_code():
    spec = dict(name="web_orders", source="pos", records="orders", event_type=dict(const="order_completed"), ts="when", ts_unit="s", user="who",
                region=dict(field="loc", default="US"), event_key="oid", payload=dict(order_id="oid", order_total="amt", currency=dict(const="USD"), store_id=dict(const="WEB"),
                                                                                  channel=dict(const="web"), device_id=dict(const="browser")), defaults=dict(app_version="web-9"))
    c = adapters.MappingConnector(json.loads(json.dumps(spec)))                                                    # it could have come from a JSON file
    ev, man, rej = c.normalize({"orders": [dict(oid="W1", when=1797000000, who="c00009", amt=12.0, loc="CA")]})
    assert len(ev) == 1 and not rej and ev[0]["region"] == "CA" and ev[0]["payload"]["channel"] == "web" and ids.is_valid(ev[0]["event_id"]) and man[0]["amount"] == 12.0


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
