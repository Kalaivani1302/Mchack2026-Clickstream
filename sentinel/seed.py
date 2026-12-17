"""Demo week for the live contract, written straight into the warehouse tables the sink loader would fill.

Why this exists: the pipeline (phone app -> gateway -> Kafka -> loader) produces data slowly and in small amounts. Governance, funnels, segments and the
trust score need volume, so this simulates one realistic week: three campaigns (email, push, SMS), offers, orders, loyalty credits, US/Canada consent,
and the faults Sentinel must find. Faults are *simulated* (the gateway's per-minute quota really rejects the burst), not hard-coded counts.
It is demonstration data and is labelled as such in the UI.
"""
from __future__ import annotations

import hashlib
import json
import random
from datetime import datetime, timedelta, timezone

from . import ids
from .sqlutil import js, now_ts, ts
from .traffic import WAVE
from .warehouse import bulk_insert

QUOTAS = {"mobile_app": 58, "pos": 400, "loyalty_platform": 400, "campaign_platform": 5000}      # the campaign platform sends in batches
TOPIC, PARTITIONS = "clickstream-ingestion", 6
CAMPAIGNS = [dict(id="CMP-BREAKFAST-W1", channel="email", offer="OFF-BREAKFAST", at=0.12, share=0.62, flash=False),
             dict(id="CMP-LUNCH-FLASH", channel="push", offer="OFF-BUNDLE", at=0.50, share=0.55, flash=True),
             dict(id="CMP-WEEKEND-SMS", channel="sms", offer="OFF-FRIES", at=0.78, share=0.55, flash=False)]
NOTES = ["leave at the door, call me on 416-555-0198", "please email the receipt to jane.doe@example.com", "ring twice. my number is (212) 555-0147",
         "gate code 4412, text 647.555.0123 on arrival", "send invoice to sam.lee@example.org"]
RESET_TABLES = ("raw_events", "kafka_log", "manifest", "gateway_attempts", "consent_log", "bronze_events", "quarantine", "dead_letter", "loader_state",
                "trust_history", "alerts", "proposed_actions", "suppressed_subjects", "audience_exports", "schema_fixes", "recon_settings")


def _h(user_id: str) -> str:
    return hashlib.sha256(user_id.encode()).hexdigest()[:16]


def build_demo(customers: int = 1500, days: int = 7, seed: int = 7, now: datetime | None = None, faults: bool = True) -> dict:
    rng = random.Random(seed)
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(second=0, microsecond=0)
    end = now - timedelta(minutes=10)                                   # everything has had time to land: nothing is merely "pending"
    start = end - timedelta(days=days)
    span = (end - start).total_seconds()
    at = lambda frac, extra=0.0: start + timedelta(seconds=span * frac + extra)

    cust = []
    for i in range(customers):
        us = rng.random() < 0.70
        cust.append(dict(user_id=f"c{i:05d}", region="US" if us else "CA", member=rng.random() < 0.6, device=f"dev-{rng.randrange(10**6):06d}"))
    consent = []
    for c in cust:
        us = c["region"] == "US"
        r = rng.random()
        grant, withdraw = (0.78, 0.06) if us else (0.38, 0.04)
        when = start - timedelta(days=rng.randint(5, 60), hours=rng.randint(0, 23))
        if r < grant:
            consent.append((c["user_id"], c["region"], "marketing_email", "granted", when))
        elif r < grant + withdraw:
            consent.append((c["user_id"], c["region"], "marketing_email", "granted", when))
            consent.append((c["user_id"], c["region"], "marketing_email", "withdrawn", start + timedelta(seconds=rng.uniform(0.05, 0.95) * span)))
        c["consent_email"] = "granted" if r < grant else ("withdrawn" if r < grant + withdraw else "unknown")
        if rng.random() < (0.85 if us else 0.70):
            consent.append((c["user_id"], c["region"], "analytics", "granted", when))

    ev = []                                                              # dicts: source, event_type, ts, user, region, payload (intended), tags

    def add(source, et, t, c, payload, **tags):
        ev.append(dict(source=source, event_type=et, ts=t, user_id=c["user_id"], region=c["region"], payload=payload, **tags))

    orders = []                                                          # for loyalty and organic traffic
    order_seq = itertools_count()

    def new_order(c, t, offer=None, campaign=None, channel=None):
        n = next(order_seq)
        ch = channel or ("in_app" if rng.random() < 0.55 else "pos")
        total = round(rng.uniform(6, 34) if offer else rng.uniform(4, 28), 2)
        cur = "CAD" if c["region"] == "CA" else "USD"
        p = dict(order_id=f"O{n:06d}", order_total=total, currency=cur, store_id=f"S{rng.randrange(1, 40):03d}", channel=ch,
                 app_version="5.2.0" if (ch == "in_app" and t > at(0.55) and rng.random() < 0.45) else "5.1.0", device_id=c["device"])
        if offer:
            p.update(offer_id=offer, campaign_id=campaign, items_count=rng.randint(1, 4))
        src = "mobile_app" if ch == "in_app" else "pos"
        add(src, "order_completed", t, c, p, order=True, member=c["member"], total=total)
        orders.append((c, t, p, src))
        return p

    # ---- campaigns ---------------------------------------------------------------------------------------------------------------
    for camp in CAMPAIGNS:
        ch, W = camp["channel"], WAVE[camp["channel"]]
        t0 = at(camp["at"])
        share = min(0.95, 825 / customers) if camp["flash"] else camp["share"]            # the flash audience is sized so the burst is a burst at any scale
        for c in rng.sample(cust, int(customers * share)):
            u = c["user_id"]
            loc = "en-CA" if c["region"] == "CA" else "en-US"
            common = dict(campaign_id=camp["id"], channel=ch, locale=loc, **W["base"])
            mid = f"M-{camp['id'][4:9]}-{u}"
            msg = lambda extra=None: {**common, "variant_id": "A" if rng.random() < 0.5 else "B", "message_id": mid, **(extra or {})}
            add("campaign_platform", "campaign_audience_assigned", t0 + timedelta(seconds=rng.uniform(0, 30)), c,
                {**common, "audience_id": "AUD-" + camp["id"][4:9], "assignment_reason": "rule", "is_control": False})
            ok = (c["consent_email"] == "granted") if (c["region"] == "CA" and ch == "email") else (c["consent_email"] != "withdrawn")
            if not ok:
                add("campaign_platform", "campaign_message_suppressed", t0 + timedelta(seconds=rng.uniform(30, 90)), c, {**common, "suppression_reason": "no_consent"})
                continue
            ts_sent = t0 + timedelta(seconds=rng.uniform(60, 600))
            if "sent" in W["stages"]:
                add("campaign_platform", "campaign_message_sent", ts_sent, c, msg(W.get("sent")))
            td = ts_sent + timedelta(seconds=rng.uniform(1, 8))
            if W.get("failed") and rng.random() < 0.03:
                add("campaign_platform", "campaign_message_failed", td, c, msg(W["failed"]))
                continue
            add("campaign_platform", "campaign_message_delivered", td, c, msg())
            if ch == "email" and rng.random() < 0.008:
                add("campaign_platform", "campaign_message_unsubscribed", td + timedelta(minutes=rng.uniform(2, 120)), c,
                    {**common, "message_id": mid, "unsubscribe_method": "link", "unsubscribe_scope": "all"}, unsub=True)
                continue
            fast = camp["flash"] and rng.random() < 0.75
            p_open, p_click = (0.85, 0.75) if camp["flash"] else (0.38, 0.34)
            t = td + timedelta(seconds=rng.expovariate(1 / (40 if fast else 1500)))
            opened = "opened" in W["stages"] and rng.random() < p_open
            if opened:
                add("campaign_platform", "campaign_message_opened", t, c, msg(W.get("opened")))
            if not (rng.random() < p_click and (opened or "opened" not in W["stages"])):
                continue
            t += timedelta(seconds=rng.expovariate(1 / (18 if fast else 200)))
            add("campaign_platform", "campaign_message_clicked", t, c, msg(W.get("clicked")))
            op = dict(offer_id=camp["offer"], campaign_id=camp["id"], channel="in_app", app_version="5.2.0" if t > at(0.55) and rng.random() < 0.45 else "5.1.0",
                      device_id=c["device"], message_id=mid)
            t += timedelta(seconds=rng.uniform(4, 20))
            if rng.random() < 0.9:
                add("mobile_app", "offer_viewed", t, c, dict(op, placement="home_banner"))
                if rng.random() < (0.88 if camp["flash"] else 0.62):
                    t += timedelta(seconds=rng.uniform(6, 40))
                    add("mobile_app", "offer_activated", t, c, dict(op), activated=camp["offer"])
                    if rng.random() < (0.40 if camp["flash"] else 0.21):
                        t += timedelta(seconds=rng.expovariate(1 / (70 if fast else 3600)) + 20)
                        new_order(c, t, camp["offer"], camp["id"], channel="in_app")
    # ---- organic orders (no offer): POS and app ------------------------------------------------------------------------------------
    for c in cust:
        for _ in range(rng.choices([0, 1, 2, 3], [0.30, 0.38, 0.22, 0.10])[0]):
            new_order(c, at(rng.random()), channel=None)
    # ---- loyalty credits for members' orders ------------------------------------------------------------------------------------------
    led = itertools_count()
    for (c, t, p, src) in list(orders):
        if not c["member"]:
            continue
        r = rng.random()
        if faults and r < 0.02:
            continue                                                     # defect: the order never earned points
        pts = int(round(p["order_total"]))
        if faults and 0.02 <= r < 0.04:
            pts += 5                                                     # defect: wrong points
        add("loyalty_platform", "loyalty_points_credited", t + timedelta(seconds=rng.uniform(20, 90)), c,
            dict(order_id=p["order_id"], points=pts, ledger_id=f"L{next(led):06d}"))
        if faults and 0.04 <= r < 0.055:
            add("loyalty_platform", "loyalty_points_credited", t + timedelta(seconds=rng.uniform(100, 200)), c,
                dict(order_id=p["order_id"], points=pts, ledger_id=f"L{next(led):06d}"))   # defect: credited twice
    ev = [e for e in ev if e["ts"] <= end]
    ev.sort(key=lambda e: e["ts"])

    # ---- what each source INTENDED, what the gateway did, what Kafka and the warehouse got ----------------------------------------------
    manifest, attempts, kafka, raw, dedupe = [], [], [], [], set()
    minute_used = {}
    offsets = [0] * PARTITIONS
    drift_cut, rename_cut, pii_cut = at(0.55), at(0.70), at(0.40)
    sink_lo, sink_hi = at(0.12, 600), at(0.12, 600 + 5400)                           # a 90-minute sink outage right after the first campaign went out
    for k, e in enumerate(ev):
        eid = ids.new_event_id(e["ts"])
        while eid in dedupe:
            eid = ids.new_event_id(e["ts"])
        dedupe.add(eid)
        e["event_id"], p = eid, e["payload"]
        amount = p.get("order_total") if e["event_type"] == "order_completed" else None
        manifest.append((int(eid), e["source"], e["event_type"], ts(e["ts"]), e["user_id"], e["region"], amount, p.get("currency"), p.get("order_id"),
                         p.get("offer_id"), p.get("campaign_id"), p.get("channel"), p.get("message_id"), ts(e["ts"])))
        sent = json.loads(json.dumps(p))                                 # what actually goes on the wire (may drift)
        if faults and e["source"] == "mobile_app":
            if e["event_type"] == "order_completed" and e["ts"] > drift_cut and sent.get("app_version") == "5.2.0":
                sent["order_total"] = str(sent["order_total"])           # TYPE_CHANGE
            if e["event_type"] == "offer_activated" and e["ts"] > rename_cut and sent.get("app_version") == "5.2.0" and rng.random() < 0.6:
                sent["offerId"] = sent.pop("offer_id")                   # FIELD_RENAMED
            if e["event_type"] == "order_completed" and e["ts"] > pii_cut and rng.random() < 0.025:
                sent["delivery_note"] = rng.choice(NOTES)                # unregistered free-text field carrying personal data
            if e["event_type"] == "order_completed" and e["ts"] > at(0.80) and rng.random() < 0.012:
                sent.pop("order_id", None)                               # MISSING_REQUIRED
        minute = (e["source"], int(e["ts"].timestamp() // 60))
        used = minute_used.get(minute, 0)
        if used >= QUOTAS[e["source"]]:
            attempts.append((f"req-{k:07d}", int(eid), e["event_type"], e["source"], 429, "rate limit exceeded", ts(e["ts"])))
            continue
        minute_used[minute] = used + 1
        attempts.append((f"req-{k:07d}", int(eid), e["event_type"], e["source"], 200, "accepted", ts(e["ts"] + timedelta(milliseconds=120))))
        part = sum(map(ord, e["user_id"])) % PARTITIONS
        off = offsets[part]; offsets[part] += 1
        kt = e["ts"] + timedelta(milliseconds=300)
        kafka.append((TOPIC, part, off, int(eid), e["event_type"], e["source"], e["user_id"], ts(kt)))
        drop = faults and (sink_lo <= e["ts"] <= sink_hi and rng.random() < 0.22 or (e["event_type"] == "campaign_message_unsubscribed" and rng.random() < 0.25))
        if drop:
            continue                                                     # consumed from Kafka, never landed
        landed = kt + timedelta(seconds=rng.uniform(1.5, 4))
        row = (f"{part}-{off}", TOPIC, part, off, int(eid), e["source"], e["event_type"], sent.get("channel"), ts(e["ts"]), e["user_id"], e["region"], 1, js(sent), ts(landed))
        raw.append(row)
        if faults and rng.random() < 0.006:
            raw.append((f"{part}-{off}-r",) + row[1:13] + (ts(landed + timedelta(seconds=3)),))        # duplicate delivery
    cons = [(u, r, pu, st, ts(w), ts(w)) for (u, r, pu, st, w) in consent]
    # an unsubscribe is also a consent withdrawal (that is what the opt-out is for)
    for e in ev:
        if e.get("unsub"):
            cons.append((e["user_id"], e["region"], "marketing_email", "withdrawn", ts(e["ts"]), ts(e["ts"])))
    return dict(manifest=manifest, attempts=attempts, kafka=kafka, raw=raw, consent=cons, customers=cust, now=now, start=start, end=end, faults=faults,
                quotas=dict(QUOTAS), events=len(ev))


def itertools_count():
    import itertools
    return itertools.count(1)


def reset_warehouse(conn, keep_audit: bool = False):
    for t in RESET_TABLES + (() if keep_audit else ("action_audit",)):
        conn.execute(f"DELETE FROM {t}")


def seed_warehouse(wh, customers: int = 1500, days: int = 7, seed: int = 7, now: datetime | None = None, faults: bool = True, reset: bool = True) -> dict:
    """Create the schema if needed and load a demo week. Returns the counts written (and the quotas the demo gateway enforced)."""
    wh.ensure_schema()
    d = build_demo(customers, days, seed, now, faults)
    with wh.tx() as c:
        if reset:
            reset_warehouse(c)
        bulk_insert(c, "manifest", ["event_id", "source", "event_type", "event_ts", "user_id", "region", "amount", "currency", "order_id", "offer_id", "campaign_id",
                                    "channel", "message_id", "reported_at"], d["manifest"])
        bulk_insert(c, "gateway_attempts", ["request_id", "event_id", "event_type", "source", "status", "note", "attempt_ts"], d["attempts"], ignore=False)
        bulk_insert(c, "kafka_log", ["kafka_topic", "kafka_partition", "kafka_offset", "event_id", "event_type", "source", "user_id", "kafka_ts"], d["kafka"])
        bulk_insert(c, "raw_events", ["landing_id", "kafka_topic", "kafka_partition", "kafka_offset", "event_id", "source", "event_type", "channel", "event_ts", "user_id",
                                      "region", "schema_version", "payload", "landed_at"], d["raw"])
        bulk_insert(c, "consent_log", ["user_id", "region", "purpose", "status", "effective_at", "recorded_at"], d["consent"])
        c.execute("DELETE FROM recon_settings")
        c.execute("INSERT INTO recon_settings (grace_s, as_of) VALUES (?, ?)", (60, ts(d["now"])))
    return dict(events=d["events"], manifest=len(d["manifest"]), attempts=len(d["attempts"]), rejected_429=sum(1 for a in d["attempts"] if a[4] == 429),
                kafka=len(d["kafka"]), landed=len(d["raw"]), consent=len(d["consent"]), customers=len(d["customers"]), quotas=d["quotas"], now=d["now"])
