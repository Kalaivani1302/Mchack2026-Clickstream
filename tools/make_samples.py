"""Generate a small, consistent sample dataset by running the REAL gateway and SDK client.

Every file under data/samples is produced by the system itself, so the stage logs agree with each other.
Covers all three sources and every failure mode: 429, 413, 400, sink drop, duplicate landing, schema drift.
Run:  python tools/make_samples.py
"""
from __future__ import annotations

import os as _os

for _v in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):          # numpy's math library reserves memory per CPU thread; on some Windows
    _os.environ.setdefault(_v, "1")                                                # and virtual-desktop machines that fails at start-up. One thread is plenty here.

import json
import random
import shutil
import sys
import tempfile
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "gateway"))

from gateway.server import make_server          # noqa: E402
from gateway.sim_client import SimClient, iso   # noqa: E402
from sentinel import ids  # noqa: E402
from sentinel.live import LiveStore, live_report  # noqa: E402

OUT = ROOT / "data" / "samples"


def main():
    tmp = tempfile.mkdtemp()
    srv, gw = make_server("127.0.0.1", 0, tmp, quotas={"mobile_app": 1000, "pos": 1000, "loyalty_platform": 1000})
    base = f"http://127.0.0.1:{srv.server_address[1]}"
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    gen = datetime.now(timezone.utc).replace(microsecond=0)
    t0 = gen - timedelta(minutes=30)                     # the business events happened 30 minutes before generation
    at = lambda s: t0 + timedelta(seconds=s)
    app, pos, loy, cmp_ = SimClient(base), SimClient(base, "pos"), SimClient(base, "loyalty_platform"), SimClient(base, "campaign_platform")
    ROLES: dict = {}

    def ev(client, role, etype, user, region, payload, sec):
        """Event ids are 16-digit numeric strings built from the event time; the random part is fixed per role so a role keeps its id shape."""
        e = client.event(etype, user, region, payload, ts=at(sec))
        e["event_id"] = ids.new_event_id(at(sec), rng=random.Random(role))
        ROLES[role] = e["event_id"]
        return e

    common = lambda uid, ver="5.1.0": dict(app_version=ver, device_id="dev-" + uid)
    offer = lambda uid, **x: dict(offer_id="OFF-BUNDLE", campaign_id="CMP-HOLIDAY-26", channel="in_app", **common(uid), **x)
    order = lambda oid, total, cur, uid, ver="5.1.0", **x: dict(order_id=oid, order_total=total, currency=cur, store_id="S001", channel="in_app",
                                                                items_count=3, **common(uid, ver), **x)
    camp = lambda ch, **x: dict(campaign_id="CMP-HOLIDAY-26", channel=ch, variant_id="A", locale="en-US", **x)

    # ---- consent history (append-only, effective-dated) ----
    for r in [("c001", "US", "granted", -5 * 1440), ("c002", "US", "granted", -5 * 1440), ("c002", "US", "withdrawn", 10),
              ("c005", "CA", "granted", -3 * 1440)]:
        app._post("/v1/consent", dict(user_id=r[0], region=r[1], purpose="marketing_email", status=r[2], effective_at=iso(at(r[3] * 60))))

    # ---- mobile app, POS, loyalty (as before, now with numeric ids and the channel attribute) ----
    m1 = ev(app, "m001", "offer_viewed", "c001", "US", offer("c001", placement="home_banner"), 0)
    m2 = ev(app, "m002", "offer_activated", "c001", "US", offer("c001"), 20)
    m3 = ev(app, "m003", "order_completed", "c001", "US", order("O-1001", 12.50, "USD", "c001", offer_id="OFF-BUNDLE", campaign_id="CMP-HOLIDAY-26",
                                                              message_id="M-E-1", attributed_channel="email"), 90)
    m4 = ev(app, "m004", "order_completed", "c002", "US", order("O-1002", 8.00, "USD", "c002", offer_id="OFF-BUNDLE"), 100)
    m5 = ev(app, "m005", "order_completed", "c003", "US", order("O-1003", 15.00, "USD", "c003"), 110)
    m6 = ev(app, "m006", "order_completed", "c004", "US", order("O-1004", "9.99", "USD", "c004", ver="5.2.0"), 120)   # string amount: schema drift
    m6_intended = json.loads(json.dumps(m6)); m6_intended["payload"]["order_total"] = 9.99
    p1 = ev(pos, "p001", "order_completed", "c006", "US", dict(order_id="T-5001", order_total=22.40, currency="USD", store_id="S077",
                                                              channel="pos", items_count=3, app_version="pos-1.0", device_id="terminal-7"), 130)
    p2 = ev(pos, "p002", "order_completed", "c007", "US", dict(order_id="T-5002", order_total=31.00, currency="USD", store_id="S077",
                                                              channel="pos", items_count=4, app_version="pos-1.0", device_id="terminal-7"), 140)
    p2_big = json.loads(json.dumps(p2)); p2_big["payload"]["receipt_blob"] = "x" * (70 * 1024)                     # oversize: HTTP 413
    l1 = ev(loy, "l001", "loyalty_points_credited", "c001", "US", dict(order_id="O-1001", points=12, ledger_id="L-9001", tier="gold"), 150)
    l2 = ev(loy, "l002", "loyalty_points_credited", "c006", "US", dict(order_id="T-5001", points=22, ledger_id="L-9002"), 160)

    # ---- campaign platform: one event per channel family and lifecycle stage ----
    k = {}
    k["k001"] = ev(cmp_, "k001", "campaign_audience_assigned", "c001", "US", camp("email", audience_id="AUD-LAPSED", assignment_reason="rule", is_control=False), -300)
    k["k002"] = ev(cmp_, "k002", "campaign_message_sent", "c001", "US", camp("email", message_id="M-E-1", email_type="promotional", template_id="T-WINBACK-01"), -240)
    k["k003"] = ev(cmp_, "k003", "campaign_message_delivered", "c001", "US", camp("email", message_id="M-E-1"), -235)
    k["k004"] = ev(cmp_, "k004", "campaign_message_opened", "c001", "US", camp("email", message_id="M-E-1", is_machine_open=False), -60)
    k["k005"] = ev(cmp_, "k005", "campaign_message_clicked", "c001", "US", camp("email", message_id="M-E-1", link_id="L-OFFER-1", destination_type="offer_detail"), -30)
    k["k006"] = ev(cmp_, "k006", "campaign_message_failed", "c008", "US", camp("email", message_id="M-E-2", bounce_type="hard", bounce_reason="invalid_address"), -230)
    k["k007"] = ev(cmp_, "k007", "campaign_message_delivered", "c001", "US", camp("push", message_id="M-P-1", push_platform="ios", push_provider="apns",
                                                                                 push_type="promotional", delivery_latency_ms=820), -200)
    k["k008"] = ev(cmp_, "k008", "campaign_message_failed", "c009", "US", camp("push", message_id="M-P-2", push_platform="android", push_provider="fcm",
                                                                              failure_reason="token_expired"), -199)
    k["k009"] = ev(cmp_, "k009", "campaign_message_suppressed", "c002", "US", camp("sms", suppression_reason="no_consent"), -190)
    k["k010"] = ev(cmp_, "k010", "campaign_message_unsubscribed", "c010", "US", camp("sms", message_id="M-S-1", unsubscribe_method="reply_stop",
                                                                                    unsubscribe_scope="all_marketing"), -180)
    k["k011"] = ev(cmp_, "k011", "campaign_message_delivered", "c001", "US", camp("kiosk", message_id="M-K-1", store_id="S077", kiosk_id="K-3",
                                                                                 screen_zone="checkout_upsell", display_trigger="item_added"), -170)
    k["k012"] = ev(cmp_, "k012", "campaign_message_sent", "c011", "US", camp("email", message_id="M-E-3", email_type="promotional", push_provider="apns"), -160)  # push attribute on email

    # manifests first: each source records what it generated, on its own path
    app.manifest([m1, m2, m3, m4, m5, m6_intended]); pos.manifest([p1, p2]); loy.manifest([l1, l2]); cmp_.manifest(list(k.values()))

    gw.configure(dict(quota=3, source="mobile_app", reset_window=True))
    for e in (m1, m2, m3):
        assert app.send([e])[0] == 200
    assert app.send([m4])[0] == 429                                           # over quota
    gw.configure(dict(quota=1000, source="mobile_app", reset_window=True))
    gw.configure(dict(sink_drop_pct=100)); assert app.send([m5])[0] == 200     # accepted, in Kafka, never lands (sink drop)
    gw.configure(dict(sink_drop_pct=0)); assert app.send([m6])[0] == 200       # lands, fails validation (type change)
    assert pos.send([p1])[0] == 200
    assert pos.send([p2_big])[0] == 413                                        # over the 64KB cap
    assert loy.send([l1])[0] == 200
    gw.configure(dict(dup_pct=100)); assert loy.send([l2])[0] == 200; gw.configure(dict(dup_pct=0))   # lands twice
    assert app._post("/v1/events", None, raw=b"{not json")[0] == 400          # unparseable: no event id
    gw.configure(dict(quota=5, source="campaign_platform", reset_window=True))
    for r in ("k001", "k002", "k003", "k004", "k005"):
        assert cmp_.send([k[r]])[0] == 200
    assert cmp_.send([k["k006"]])[0] == 429                                    # campaign platform over its own quota: a bounce is never recorded
    gw.configure(dict(quota=1000, source="campaign_platform", reset_window=True))
    for r in ("k007", "k008", "k009"):
        assert cmp_.send([k[r]])[0] == 200
    gw.configure(dict(sink_drop_pct=100)); assert cmp_.send([k["k010"]])[0] == 200; gw.configure(dict(sink_drop_pct=0))   # an opt-out lost at the sink
    for r in ("k011", "k012"):
        assert cmp_.send([k[r]])[0] == 200

    # ---- copy what the pipeline wrote ----
    shutil.rmtree(OUT, ignore_errors=True); OUT.mkdir(parents=True)
    for name in ("manifest", "attempts", "kafka", "warehouse", "consent"):
        shutil.copy(Path(tmp) / f"{name}.jsonl", OUT / f"{name}.jsonl")
    def clean(v):                       # valid JSON only: NaN -> null, 3.0 -> 3, timestamps -> ISO strings
        if isinstance(v, float):
            return None if v != v else (int(v) if v.is_integer() and abs(v) < 1e15 and not isinstance(v, bool) else v)
        if isinstance(v, dict):
            return {k: clean(x) for k, x in v.items()}
        if isinstance(v, (list, tuple)):
            return [clean(x) for x in v]
        return v
    dump = lambda name, rows: (OUT / name).write_text("".join(json.dumps(clean(r), default=str, separators=(",", ":")) + "\n" for r in rows))
    # events exactly as each source sent them (wire format), one file per source
    dump("events_mobile_app.jsonl", [m1, m2, m3, m4, m5, m6])
    dump("events_campaign_platform.jsonl", list(k.values()))
    dump("events_pos.jsonl", [p1, {**p2, "payload": {**p2["payload"], "receipt_blob": "<70KB omitted>"}}])
    dump("events_loyalty_platform.jsonl", [l1, l2])
    # what Sentinel derives from the landing table
    as_of = gen + timedelta(minutes=5)
    ls = LiveStore(tmp)
    rep = live_report(ls, now=as_of.replace(tzinfo=None), grace_s=60, window_s=900)
    dump("bronze_events.jsonl", [{c: v for c, v in r.items() if v is not None and v == v} | {"healed": bool(r.get("healed"))} for r in ls.bronze.to_dict("records")])
    dump("quarantine.jsonl", ls.quarantine.to_dict("records"))
    states = {r.event_id: dict(state=r.state, stage_lost=r.stage_lost, cause=r.cause) for r in rep["rec"]["events"].itertuples()}
    (OUT / "expected_states.json").write_text(json.dumps(dict(
        as_of=as_of.strftime("%Y-%m-%d %H:%M:%S"), grace_s=60, roles=ROLES,
        note="Answer key produced by the Python reconciler; tests/test_sql.py checks the SQL views reproduce it.", states=states), indent=2))
    srv.shutdown()
    print("wrote", OUT)
    for p in sorted(OUT.iterdir()):
        print(f"  {p.name:34s} {sum(1 for _ in open(p)) if p.suffix == '.jsonl' else '-':>3} rows")
    inv = {v: r for r, v in ROLES.items()}
    print("states:", {inv[k]: v["state"] + ("/" + v["cause"] if v["cause"] else "") for k, v in states.items()})


if __name__ == "__main__":
    main()
