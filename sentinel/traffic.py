"""Data generators that drive the GATEWAY the way the phone app does, so the control tower (or a script) can create events.
Everything goes through the public endpoints: manifest first, then the events, exactly as a real source would send them."""
from __future__ import annotations

import json
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from gateway.sim_client import SimClient


class AdminRequired(Exception):
    pass


def _json(base, path, doc=None, token=None, key=None, method=None, timeout=60):
    h = {"Content-Type": "application/json", **({"X-Admin-Token": token} if token else {}), **({"X-Api-Key": key} if key else {})}
    req = urllib.request.Request(base.rstrip("/") + path, data=None if doc is None and method != "POST" else json.dumps(doc or {}).encode(), method=method or ("POST" if doc is not None else "GET"), headers=h)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def stats(base) -> dict:
    return _json(base, "/v1/stats")[1]


def admin(base, token, path, doc=None, timeout=120) -> dict:
    code, out = _json(base, path, doc or {}, token=token, method="POST", timeout=timeout)
    if code in (401, 403):
        raise AdminRequired("The gateway refused an admin action: enter the admin token (it is in local.env as ADMIN_TOKEN).")
    return out


def reset(base, token=None) -> dict:
    return admin(base, token, "/admin/reset")


def set_faults(base, token=None, sink_drop_pct=0, dup_pct=0, sink_delay_s=0) -> dict:
    return admin(base, token, "/admin/config", dict(sink_drop_pct=sink_drop_pct, dup_pct=dup_pct, sink_delay_s=sink_delay_s))


def _offer(i, **kw):
    return dict(offer_id="OFF-BUNDLE", campaign_id="CMP-HOLIDAY-26", channel="in_app", app_version="5.1.0", device_id=f"dev-{i}", **kw)


def _cust(i):
    return f"c{i:03d}", ("US" if i % 3 else "CA")


def _send_each(client: SimClient, events, workers=10):
    """One request per event, in parallel (a burst). Returns (accepted, rejected events)."""
    def one(e):
        st, _ = client._post("/v1/events", {"events": [e]})
        return e, st
    with ThreadPoolExecutor(workers) as ex:
        res = list(ex.map(one, events))
    return [e for e, st in res if st == 200], [e for e, st in res if st != 200]


def _manifest(client: SimClient, events, chunk=100):
    for i in range(0, len(events), chunk):
        client.manifest(events[i:i + chunk])


def rate_limit_story(base, token=None, orders=None) -> dict:
    """Scenario 1: customers activated an offer earlier; a promo burst of purchases then exceeds the API quota."""
    quota = int(stats(base).get("quotas", {}).get("mobile_app", 58))
    n_orders = orders or max(100, quota + 40)
    n_cust = round(n_orders * 2.4)
    app, now = SimClient(base), datetime.now(timezone.utc)
    stamp = now - timedelta(minutes=50)
    seeds, orders_ev = [], []
    for i in range(n_cust):
        u, rg = _cust(i)
        seeds.append(app.event("offer_viewed", u, rg, _offer(i, placement="home_banner"), ts=stamp - timedelta(seconds=60)))
        seeds.append(app.event("offer_activated", u, rg, _offer(i), ts=stamp))
    for i in range(n_orders):
        u, rg = _cust(i)
        orders_ev.append(app.event("order_completed", u, rg, dict(order_id=f"O{i:04d}", order_total=float(10 + i % 30), currency="CAD" if rg == "CA" else "USD",
                                                                 store_id="S001", channel="in_app", offer_id="OFF-BUNDLE", items_count=3, app_version="5.1.0",
                                                                 device_id=f"dev-{i}"), ts=stamp + timedelta(seconds=120)))
    _manifest(app, seeds + orders_ev)
    for i in range(0, len(seeds), 100):                                   # history: already happened earlier, so it does not count as today's traffic
        admin(base, token, "/admin/backfill", dict(source="mobile_app", events=seeds[i:i + 100]), timeout=300)
    admin(base, token, "/admin/config", dict(quota=quota, source="mobile_app", reset_window=True))
    accepted, rejected = _send_each(app, orders_ev)
    return dict(customers=n_cust, orders=n_orders, accepted=len(accepted), rejected=len(rejected), quota=quota, outbox=rejected)


def replay(base, events, token=None, raise_quota_to=None) -> dict:
    """The SDK queue resending what was rejected. Optionally raises the mobile quota first (the 'approve' action)."""
    if raise_quota_to:
        admin(base, token, "/admin/config", dict(quota=int(raise_quota_to), source="mobile_app", reset_window=True))
    ok, bad = _send_each(SimClient(base), events)
    return dict(replayed=len(ok), still_rejected=len(bad), outbox=bad)


def contract_break(base) -> dict:
    """Scenario 2: an app release breaks the contract (string amount, renamed field, missing ids). The gateway accepts all of it."""
    c, t = SimClient(base), datetime.now(timezone.utc) - timedelta(minutes=15)
    common = dict(app_version="5.2.0", device_id="dev-x")
    sent, intended = [], []
    for i in range(12):
        e = c.event("order_completed", f"d{i}", "US", dict(order_id=f"S{i}", order_total=350, currency="USD", store_id="S1", channel="in_app", **common), ts=t)
        intended.append(json.loads(json.dumps(e))); e["payload"]["order_total"] = "350"; sent.append(e)
    for i in range(8):
        e = c.event("offer_activated", f"r{i}", "US", dict(offer_id="OFF-BUNDLE", campaign_id="CMP-HOLIDAY-26", channel="in_app", **common), ts=t)
        intended.append(json.loads(json.dumps(e))); e["payload"]["offerId"] = e["payload"].pop("offer_id"); sent.append(e)
    e = c.event("order_completed", "m1", "US", dict(order_id="M1", order_total=9.0, currency="USD", store_id="S1", channel="in_app", **common), ts=t)
    intended.append(json.loads(json.dumps(e))); e["payload"].pop("order_id"); sent.append(e)
    e = c.event("offer_viewed", "z1", "US", _offer(1), ts=t)
    intended.append(json.loads(json.dumps(e))); e["user_id"] = None; sent.append(e)
    _manifest(c, intended)
    acc, rej = _send_each(c, sent)
    return dict(events=len(sent), accepted=len(acc), rejected=len(rej))


def sink_trouble(base, token=None, drop_pct=20, dup_pct=15, n=120) -> dict:
    """Scenario 3: the warehouse sink drops and repeats events. The faults are switched ON and stay on until you clear them."""
    set_faults(base, token, drop_pct, dup_pct)
    c, t = SimClient(base), datetime.now(timezone.utc) - timedelta(minutes=15)
    evs = [c.event("offer_viewed", f"s{i:03d}", "US", _offer(i, placement="push"), ts=t) for i in range(n)]
    _manifest(c, evs)
    acc, rej = _send_each(c, evs)
    return dict(events=n, accepted=len(acc), rejected=len(rej), drop_pct=drop_pct, dup_pct=dup_pct)


def loyalty_mismatch(base) -> dict:
    """Scenario 4: 10 member orders; points credited 6 times correctly-ish, once twice, once wrong, once for an order that does not exist."""
    app, loy, t = SimClient(base), SimClient(base, "loyalty_platform"), datetime.now(timezone.utc) - timedelta(minutes=15)
    orders = [app.event("order_completed", f"m{i}", "US", dict(order_id=f"LO{i}", order_total=float(10 + i), currency="USD", store_id="S1", channel="in_app",
                                                              app_version="5.1.0", device_id="d"), ts=t) for i in range(1, 11)]
    cr = lambda i, pts, oid=None: loy.event("loyalty_points_credited", f"m{i}", "US", dict(order_id=oid or f"LO{i}", points=pts, ledger_id=f"L{i}-{pts}"), ts=t + timedelta(seconds=30))
    credits = [cr(i, 1 if i == 5 else 10 + i) for i in range(1, 7)] + [cr(3, 13), cr(99, 5, "LO99")]
    _manifest(app, orders); _manifest(loy, credits)
    a1, r1 = _send_each(app, orders)
    a2, r2 = _send_each(loy, credits)
    return dict(orders=len(orders), credits=len(credits), accepted=len(a1) + len(a2), rejected=len(r1) + len(r2))


WAVE = {
    "email": dict(stages=["sent", "delivered", "opened", "clicked"], base={}, sent=dict(email_type="promotional", template_id="T-WINBACK-01"), opened=dict(is_machine_open=False),
                  clicked=dict(link_id="L-OFFER-1", destination_type="offer_detail"), failed=dict(bounce_type="hard", bounce_reason="invalid_address")),
    "push": dict(stages=["sent", "delivered", "opened", "clicked"], base=dict(push_platform="ios", push_provider="apns", push_type="promotional"), failed=dict(failure_reason="token_expired")),
    "sms": dict(stages=["sent", "delivered", "clicked"], base=dict(sms_type="promotional", sender_type="short_code"), failed=dict(failure_reason="invalid_number")),
    "in_app": dict(stages=["sent", "delivered", "clicked"], base=dict(placement="home_banner", message_format="banner")),
    "kiosk": dict(stages=["delivered", "clicked"], base=dict(store_id="S077", kiosk_id="K-3", screen_zone="menu_upsell")),
}


def campaign_wave(base, channel="email", customers=25) -> dict:
    """Campaign platform events for one channel: audience, suppression, send, delivery, failure, open, click (all valid for that channel)."""
    W, c, now = WAVE[channel], SimClient(base, "campaign_platform"), datetime.now(timezone.utc) - timedelta(seconds=30)
    evs = []

    def add(event_type, user, region, payload):
        evs.append(c.event(event_type, user, region, payload, ts=now + timedelta(milliseconds=40 * len(evs))))

    for i in range(customers):
        u, rg = _cust(i)
        loc, mid = ("en-CA" if rg == "CA" else "en-US"), f"M-{i:04d}"
        common = dict(campaign_id="CMP-HOLIDAY-26", channel=channel, locale=loc, **W["base"])
        msg = lambda extra=None: {**common, "variant_id": "A" if i % 2 else "B", "message_id": mid, **(extra or {})}
        add("campaign_audience_assigned", u, rg, {**common, "audience_id": "AUD-LAPSED", "assignment_reason": "rule", "is_control": False})
        if i % 10 == 9:
            add("campaign_message_suppressed", u, rg, {**common, "suppression_reason": "no_consent"})
            continue
        if "sent" in W["stages"]:
            add("campaign_message_sent", u, rg, msg(W.get("sent")))
        if W.get("failed") and i % 12 == 11:
            add("campaign_message_failed", u, rg, msg(W["failed"]))
            continue
        add("campaign_message_delivered", u, rg, msg())
        if "opened" in W["stages"] and i % 5 < 2:
            add("campaign_message_opened", u, rg, msg(W.get("opened")))
        if i % 3 == 0:
            add("campaign_message_clicked", u, rg, msg(W.get("clicked")))
    _manifest(c, evs)
    acc, rej = _send_each(c, evs)
    return dict(channel=channel, customers=customers, events=len(evs), accepted=len(acc), rejected=len(rej), outbox=rej)
