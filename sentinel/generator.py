"""Synthetic clickstream + pipeline simulator with deterministic fault injection.

The generator produces what a real platform would expose to a monitoring layer:
  * emitted counters      (SDK / CDP delivery counts)
  * gateway access log    (hourly status-code counts)
  * kafka producer counts (hourly)
  * the landed RAW table  (with kafka partition + offset)
  * a user/consent table  (CMP / CDP profile)
The detection engine NEVER sees the injected ground truth - it must infer it.
"""
from __future__ import annotations

import zlib

import numpy as np
import pandas as pd

from . import config as C
from . import ids as _ids

FIRST = ["liam", "olivia", "noah", "emma", "ava", "ethan", "mia", "lucas", "zoe", "arjun", "priya", "chen",
         "sofia", "omar", "hana", "diego", "nina", "ravi", "kai", "lena"]
LAST = ["smith", "patel", "nguyen", "garcia", "brown", "singh", "lee", "martin", "roy", "khan",
        "silva", "kim", "tremblay", "wong", "ali", "murphy"]
CLEAN_QUERIES = ["big mac meal", "mcflurry oreo", "breakfast near me", "coffee deals", "vegetarian options",
                 "fries large", "mcchicken", "happy meal toy"]
NOTES = ["leave at door", "ring the bell", "no onions please", "extra napkins", "call on arrival"]

PERSONAS = {
    "loyal": dict(p=0.15, sessions=14, hours=(7, 21), days=7, cart=0.85, chk=0.85, order=0.92, base=15.0),
    "breakfast": dict(p=0.22, sessions=8, hours=(6, 10), days=7, cart=0.70, chk=0.80, order=0.90, base=7.0),
    "lapsed_breakfast": dict(p=0.13, sessions=7, hours=(6, 10), days=3, cart=0.70, chk=0.80, order=0.90, base=7.0),
    "occasional": dict(p=0.30, sessions=4, hours=(11, 20), days=7, cart=0.55, chk=0.70, order=0.85, base=11.0),
    "lapsed": dict(p=0.20, sessions=4, hours=(10, 21), days=3, cart=0.55, chk=0.70, order=0.85, base=10.0),
}


def assign_partition(df: pd.DataFrame) -> pd.Series:
    """Kafka partitioner: hash(user_id or event_id) % N."""
    key = df.user_id.fillna(df.event_id)
    return (pd.util.hash_pandas_object(key, index=False).astype("uint64") % C.N_PARTITIONS).astype(int)


def _epoch(ts: str) -> int:
    return int(pd.Timestamp(ts).timestamp())


def make_users(rng: np.random.Generator, n: int) -> pd.DataFrame:
    names = list(PERSONAS)
    persona = rng.choice(names, n, p=[PERSONAS[k]["p"] for k in names])
    region = rng.choice(["US", "CA"], n, p=[0.7, 0.3])
    pref = rng.choice(C.SOURCES, n, p=[0.25, 0.55, 0.20])

    def consent(probs_us, probs_ca):
        out = np.empty(n, dtype=object)
        for reg, probs in (("US", probs_us), ("CA", probs_ca)):
            m = region == reg
            out[m] = rng.choice(["granted", "denied", "unknown"], m.sum(), p=probs)
        return out

    first, last = rng.choice(FIRST, n), rng.choice(LAST, n)
    return pd.DataFrame({
        "user_id": [f"u{i:05d}" for i in range(1, n + 1)],
        "region": region, "persona": persona, "pref_source": pref,
        "consent_marketing": consent([0.55, 0.15, 0.30], [0.40, 0.10, 0.50]),
        "consent_analytics": consent([0.80, 0.10, 0.10], [0.60, 0.15, 0.25]),
        "email": [f"{f}.{l}{i}@example.com" for i, (f, l) in enumerate(zip(first, last), 1)],
        "rollout": rng.random(n) < C.FAULTS["drift_rollout"]["share"],
    })


def make_events(rng: np.random.Generator, users: pd.DataFrame) -> pd.DataFrame:
    F = C.FAULTS
    base = _epoch(C.START)
    EPOCH_S = int(_ids.EPOCH.timestamp())
    drift_s = base + F["drift_rollout"]["day"] * 86400 + F["drift_rollout"]["hour"] * 3600
    mf = F["missing_field"]
    miss_s = base + mf["day"] * 86400 + mf["hour"] * 3600
    ver_new = F["drift_rollout"]["version"]
    rows, kb = [], []
    eid = 0
    for u in users.itertuples(index=False):
        p = PERSONAS[u.persona]
        n_s = max(1, int(rng.poisson(p["sessions"])))
        days = rng.integers(0, p["days"], n_s)
        hrs = rng.integers(p["hours"][0], p["hours"][1], n_s)
        mins = rng.integers(0, 60, n_s)
        use_pref = rng.random(n_s) < 0.8
        alt = rng.choice(C.SOURCES, n_s)
        sg = F["promo_surge"]
        if u.pref_source == "mobile_app" and not u.persona.startswith("lapsed") and rng.random() < sg["participation"]:
            k = int(rng.integers(sg["min_sessions"], sg["max_sessions"] + 1))
            days = np.concatenate([days, np.full(k, sg["day"])])
            hrs = np.concatenate([hrs, rng.integers(sg["start_hour"], sg["end_hour"], k)])
            mins = np.concatenate([mins, rng.integers(0, 60, k)])
            use_pref = np.concatenate([use_pref, np.ones(k, dtype=bool)])
            alt = np.concatenate([alt, np.full(k, "mobile_app")])
            n_s += k
        dev = f"d{zlib.crc32(u.user_id.encode()) % 10**8:08d}"
        fx = 1.35 if u.region == "CA" else 1.0
        cur = "CAD" if u.region == "CA" else "USD"
        phone = f"{'416' if u.region == 'CA' else '212'}-555-{int(rng.integers(0, 10000)):04d}"
        for i in range(n_s):
            t0 = base + int(days[i]) * 86400 + int(hrs[i]) * 3600 + int(mins[i]) * 60 + int(rng.integers(0, 60))
            src = u.pref_source if use_pref[i] else alt[i]
            uid = None if (src == "web" and rng.random() < 0.06) else u.user_id
            if src == "mobile_app":
                ver = ver_new if (u.rollout and t0 >= drift_s) else "5.1.0"
            else:
                ver = "web-2026.12" if src == "web" else "k-3.4"
            store_id = f"S{int(rng.integers(1, 41)):03d}"
            seq, t = [], 0
            if src == "mobile_app":
                seq.append(("app_open", 0))
            for _ in range(int(rng.integers(1, 4))):
                t += int(rng.integers(5, 60)); seq.append(("menu_view", t))
            if rng.random() < 0.25:
                t += int(rng.integers(5, 40)); seq.append(("search", t))
            cv = round(float(rng.gamma(4.0, p["base"] / 4.0)) + 2.0, 2) * fx
            cv = round(cv, 2)
            if rng.random() < p["cart"]:
                t += int(rng.integers(10, 90)); seq.append(("add_to_cart", t))
                if rng.random() < p["chk"]:
                    t += int(rng.integers(10, 90)); seq.append(("checkout_start", t))
                    if rng.random() < p["order"]:
                        t += int(rng.integers(20, 120)); seq.append(("order_complete", t))
            for et, off in seq:
                eid += 1
                ts = t0 + off
                pl = {"app_version": ver, "device_id": dev}
                if et in ("menu_view", "add_to_cart"):
                    pl["item_id"] = f"I{int(rng.integers(1, 120)):03d}"
                if et in ("menu_view", "add_to_cart", "checkout_start", "order_complete"):
                    pl["store_id"] = store_id
                if et == "search":
                    q = CLEAN_QUERIES[int(rng.integers(0, len(CLEAN_QUERIES)))]
                    if src != "kiosk" and rng.random() < F["pii_leak_search"]:
                        q = f"order for {u.email}" if rng.random() < 0.5 else f"call me {phone}"
                    pl["query"] = q
                elif et == "add_to_cart":
                    pl.update(qty=int(rng.integers(1, 4)), currency=cur)
                    pl["cart_value"] = f"{cv:.2f}" if ver == ver_new else cv
                    if ver == ver_new and rng.random() < 0.3:
                        pl["promo_code"] = f"WIN{int(rng.integers(100, 999))}"
                elif et == "checkout_start":
                    pl.update(currency=cur)
                    pl["cart_value"] = f"{cv:.2f}" if ver == ver_new else cv
                    pl["payment_type"] = (
                        "apple_pay" if (ver == ver_new and rng.random() < 0.25)
                        else str(rng.choice(["card", "cash", "wallet"], p=[0.6, 0.15, 0.25])))
                    if src != "kiosk" and rng.random() < 0.3:
                        note = NOTES[int(rng.integers(0, len(NOTES)))]
                        if rng.random() < F["pii_leak_note"] / 0.3:
                            note = f"{note}, phone {phone}"
                        pl["delivery_note"] = note
                elif et == "order_complete":
                    pl.update(order_id=f"O{eid:08d}", order_value=cv, currency=cur)
                    if src == "web" and rng.random() < 0.20:
                        pl["loyalty_email"] = u.email
                    if src == mf["source"] and ts >= miss_s and rng.random() < mf["prob"]:
                        pl.pop(mf["field"], None)
                size = float(rng.lognormal(1.2, 0.5))
                if src == "kiosk" and et == "order_complete" and rng.random() < F["kiosk_oversize_prob"]:
                    size = float(rng.uniform(70, 200))
                if src == "kiosk" and rng.random() < F["kiosk_malformed_prob"]:
                    pl = None
                # 16-digit id: 9 digits of event time + a 7-digit counter (unique, because eid never repeats)
                rows.append((f"{100_000_000 + ts - EPOCH_S}{eid % 10 ** 7:07d}", src, et, ts, uid, u.region, pl))
                kb.append(size)
    ev = pd.DataFrame(rows, columns=["event_id", "source", "event_type", "ts_s", "user_id", "region", "payload"])
    ev["payload_kb"] = kb
    ev["ts"] = pd.to_datetime(ev.ts_s, unit="s")
    return ev.drop(columns="ts_s").sort_values(["ts", "event_id"]).reset_index(drop=True)


def simulate_pipeline(ev: pd.DataFrame, rng: np.random.Generator) -> dict:
    """Push events through Gateway -> Kafka -> Raw, injecting rate limits, caps and a sink outage."""
    F = C.FAULTS
    base = pd.Timestamp(C.START)
    status = pd.Series(200, index=ev.index)
    status[ev.payload.isna()] = 400
    status[(status == 200) & (ev.payload_kb > C.GATEWAY_PAYLOAD_CAP_KB)] = 413
    rl = F["rate_limit"]
    minute = ev.ts.dt.floor("min")
    is_src = ev.source == rl["source"]
    rank = ev[is_src].groupby(minute[is_src]).cumcount()          # ev is sorted by ts
    over = pd.Series(False, index=ev.index)
    over.loc[rank.index] = (rank >= rl["quota_per_min"]).to_numpy()
    status[(status == 200) & over] = 429                          # quota exceeded within the minute
    ev = ev.assign(status=status)
    hour = ev.ts.dt.floor("h")
    per_min = ev.assign(minute=minute).groupby(["source", "minute"]).size().rename("rpm").reset_index()
    per_min["hour"] = per_min.minute.dt.floor("h")
    gateway_load = per_min.groupby(["source", "hour"]).rpm.max().rename("peak_rpm").reset_index()
    limits = {**F["other_limits"], rl["source"]: rl["quota_per_min"]}
    emitted = ev.assign(hour=hour).groupby(["source", "event_type", "hour"]).size().rename("n").reset_index()
    gateway_log = ev.assign(hour=hour).groupby(["source", "event_type", "hour", "status"]).size().rename("n").reset_index()

    passed = ev[ev.status == 200].copy()
    passed["kafka_partition"] = assign_partition(passed)
    passed = passed.sort_values(["ts", "event_id"])
    passed["kafka_offset"] = passed.groupby("kafka_partition").cumcount()
    passed["hour"] = passed.ts.dt.floor("h")
    kafka_produced = passed.groupby(["source", "event_type", "hour"]).size().rename("n").reset_index()

    kg = F["kafka_gap"]
    g0, g1 = base + pd.Timedelta(days=kg["day"], hours=kg["start_hour"]), base + pd.Timedelta(days=kg["day"], hours=kg["end_hour"])
    lost = passed.kafka_partition.isin(kg["partitions"]) & (passed.ts >= g0) & (passed.ts < g1)
    cols = ["event_id", "source", "event_type", "ts", "user_id", "region", "payload"]
    raw = passed[~lost][cols + ["kafka_partition", "kafka_offset"]].reset_index(drop=True)
    # What a real platform can still re-send: the SDK/CDP retry queue (429s) and Kafka retention (sink gap).
    buffers = {"rate_limit": ev[ev.status == 429][cols].reset_index(drop=True),
               "kafka_gap": passed[lost][cols + ["kafka_partition", "kafka_offset"]].reset_index(drop=True)}
    return dict(raw=raw, emitted=emitted, gateway_log=gateway_log, kafka_produced=kafka_produced,
                gateway_load=gateway_load, gateway_limits=limits, replay_buffers=buffers)


def generate(seed: int = C.SEED, n_users: int = C.N_USERS) -> dict:
    rng = np.random.default_rng(seed)
    users = make_users(rng, n_users)
    events = make_events(rng, users)
    out = simulate_pipeline(events, rng)
    out["users"] = users.drop(columns=["persona"]).assign(persona=users.persona)  # persona kept for demo QA only
    return out
