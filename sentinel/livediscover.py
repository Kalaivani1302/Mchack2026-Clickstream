"""Discover & act on the LIVE warehouse: sessions, funnels, behaviour segments, and audiences that are released only when they are safe to use."""
from __future__ import annotations

import uuid

import numpy as np
import pandas as pd
from scipy.optimize import linear_sum_assignment
from sklearn.cluster import KMeans
from sklearn.preprocessing import StandardScaler

from . import config as C
from .audit import subject_hash, write_audit
from .decide import activated_no_purchase
from .livegov import CONSENT_COL, eligible_mask, rule_for
from .sqlutil import now_ts

STEPS_CUSTOMER = [("Message sent", ["campaign_message_sent"]), ("Delivered", ["campaign_message_delivered"]),
                  ("Opened or clicked", ["campaign_message_opened", "campaign_message_clicked"]), ("Offer viewed", ["offer_viewed"]),
                  ("Offer activated", ["offer_activated"]), ("Order completed", ["order_completed"])]
STEPS_SESSION = [("Offer viewed", ["offer_viewed"]), ("Offer activated", ["offer_activated"]), ("Order completed", ["order_completed"])]
RECIPES = {
    "activated_no_purchase": dict(label="Activated an offer, no purchase", rule="activated an offer, and no order within the conversion window",
                                  why="Win-back: customers who showed intent but have not bought"),
    "engaged_not_activated": dict(label="Engaged, never activated", rule="opened or clicked a campaign message, never activated an offer",
                                  why="Nudge: interested, but the offer did not land"),
    "lapsed_buyers": dict(label="Lapsed buyers", rule="at least one order, and no activity for 3+ days", why="Re-engage customers who have gone quiet"),
    "loyal_buyers": dict(label="Loyal buyers", rule="two or more orders", why="Reward and retain the best customers"),
}


def events_frame(ls) -> pd.DataFrame:
    b = ls.bronze
    if b is None or b.empty:
        return pd.DataFrame(columns=["event_id", "source", "event_type", "ts", "user_id", "region", "channel", "order_total", "currency", "offer_id", "campaign_id"])
    cols = [c for c in ["event_id", "source", "event_type", "ts", "user_id", "region", "channel", "order_total", "currency", "offer_id", "campaign_id"] if c in b.columns]
    d = b[b.user_id.notna()][cols].copy()
    d["ts"] = pd.to_datetime(d.ts)
    d["order_total"] = pd.to_numeric(d.get("order_total"), errors="coerce")
    return d


def sessionize(df: pd.DataFrame, gap_min: int = C.SESSION_GAP_MIN) -> pd.DataFrame:
    """A session ends after 30 quiet minutes. Ids are stable for a given customer and start."""
    if df.empty:
        return df.assign(session_id=pd.Series(dtype=str))
    d = df.sort_values(["user_id", "ts"]).copy()
    new = (d.user_id != d.user_id.shift()) | (d.ts.diff() > pd.Timedelta(minutes=gap_min))
    d["session_id"] = d.user_id + "-s" + new.cumsum().astype(str)
    return d


def session_stats(d: pd.DataFrame) -> dict:
    if d.empty:
        return dict(sessions=0, customers=0, events_per_session=0.0, median_minutes=0.0, with_order_pct=0.0)
    g = d.groupby("session_id")
    dur = (g.ts.max() - g.ts.min()).dt.total_seconds() / 60
    return dict(sessions=int(g.ngroups), customers=int(d.user_id.nunique()), events_per_session=round(float(g.size().mean()), 2),
                median_minutes=round(float(dur.median()), 1), with_order_pct=round(100 * float((g.event_type.apply(lambda s: (s == "order_completed").any())).mean()), 1))


def funnel(d: pd.DataFrame, steps=STEPS_CUSTOMER, key: str = "user_id") -> pd.DataFrame:
    """Customers (or sessions) that reached each step, in order: a step only counts if it happened at or after the previous one."""
    rows, prev_keys, prev_first, first_n, prev_n = [], None, None, None, None
    for name, types in steps:
        first = d[d.event_type.isin(types)].groupby(key).ts.min()
        if prev_keys is None:
            keys, firsts = set(first.index), first
        else:
            f = first.reindex(list(prev_keys)).dropna()
            ok = f[f >= prev_first.reindex(f.index)]
            keys, firsts = set(ok.index), ok
        n = len(keys)
        first_n = n if first_n is None else first_n
        rows.append(dict(step=name, count=n, pct_of_start=round(100 * n / max(first_n, 1), 1),
                         step_conversion=None if prev_n is None else round(100 * n / max(prev_n, 1), 1), drop_off=None if prev_n is None else prev_n - n))
        prev_keys, prev_first, prev_n = keys, firsts, n
    return pd.DataFrame(rows)


def funnel_distortion(ls, steps=STEPS_CUSTOMER) -> pd.DataFrame:
    """How much of each step is invisible: what the sources say happened (manifest) against what landed and validated."""
    man = ls.st["manifest"].drop_duplicates("event_id")
    b = ls.bronze.drop_duplicates("event_id") if len(ls.bronze) else ls.bronze
    rows = []
    for name, types in steps:
        exp = int(man.event_type.isin(types).sum())
        got = int(b.event_type.isin(types).sum()) if len(b) else 0
        rows.append(dict(step=name, expected_events=exp, landed_valid=got, invisible=max(exp - got, 0), invisible_pct=round(100 * max(exp - got, 0) / max(exp, 1), 1)))
    return pd.DataFrame(rows)


def user_features(d: pd.DataFrame, now) -> pd.DataFrame:
    if d.empty:
        return pd.DataFrame(columns=["user_id", "region", "recency_days", "events", "sessions", "orders", "spend_usd", "engagement", "activations"])
    x = d.copy()
    x["usd"] = np.where(x.event_type == "order_completed", x.order_total.fillna(0) * x.currency.map(C.FX_TO_USD).fillna(1.0), 0.0)
    g = x.groupby("user_id")
    f = pd.DataFrame(dict(region=g.region.last(), last_ts=g.ts.max(), events=g.size(), sessions=g.session_id.nunique(), spend_usd=g.usd.sum(),
                          orders=g.event_type.apply(lambda s: int((s == "order_completed").sum())),
                          engagement=g.event_type.apply(lambda s: int(s.isin(["campaign_message_opened", "campaign_message_clicked"]).sum())),
                          activations=g.event_type.apply(lambda s: int((s == "offer_activated").sum())))).reset_index()
    f["recency_days"] = ((pd.Timestamp(now).tz_localize(None) - f.last_ts.dt.tz_localize(None)).dt.total_seconds() / 86400).round(2)
    f["spend_usd"] = f.spend_usd.round(2)
    return f.drop(columns="last_ts")


_NAMERS = {"Loyal buyers": lambda z: z["spend_usd"] + z["orders"], "Engaged, not buying": lambda z: z["engagement"] + z["activations"] - z["orders"],
           "Lapsed buyers": lambda z: z["recency_days"] + 0.5 * z["orders"] - z["engagement"], "Low activity": lambda z: -z["engagement"] - z["orders"] - z["spend_usd"]}


def segment_users(f: pd.DataFrame, k: int = 4, seed: int = C.SEED) -> pd.DataFrame:
    """Cluster behaviour (KMeans on recency, orders, spend, engagement, activations) and give each cluster a business name."""
    cols = ["recency_days", "orders", "spend_usd", "engagement", "activations"]
    out = f.copy()
    k = min(k, len(f.drop_duplicates(subset=cols)))
    if k < 2:
        out["segment"] = "All customers"
        return out
    X = StandardScaler().fit_transform(f[cols])
    km = KMeans(n_clusters=k, n_init=10, random_state=seed).fit(X)
    out["cluster"] = km.labels_
    cent = pd.DataFrame(km.cluster_centers_, columns=cols)
    names = list(_NAMERS)[:k]
    cost = np.array([[-_NAMERS[n](cent.iloc[c]) for n in names] for c in range(k)])
    ri, ci = linear_sum_assignment(cost)
    out["segment"] = out.cluster.map({int(r): names[c] for r, c in zip(ri, ci)})
    return out


def describe_segments(seg: pd.DataFrame) -> pd.DataFrame:
    if seg.empty:
        return pd.DataFrame(columns=["segment", "customers", "avg_orders", "avg_spend_usd", "avg_engagement", "avg_recency_days"])
    return (seg.groupby("segment").agg(customers=("user_id", "count"), avg_orders=("orders", "mean"), avg_spend_usd=("spend_usd", "mean"),
                                       avg_engagement=("engagement", "mean"), avg_recency_days=("recency_days", "mean")).round(2).reset_index()
            .sort_values("customers", ascending=False))


def audience_members(snap, recipe: str) -> list[str]:
    if recipe not in RECIPES:
        raise KeyError(f"unknown recipe '{recipe}'. Available: {list(RECIPES)}")
    f = snap.features
    if recipe == "activated_no_purchase":
        ap = activated_no_purchase(snap.ls.bronze, snap.ls.st["manifest"].drop_duplicates("event_id"), snap.now, snap.params.window_s)
        return sorted(set(ap["members"].user_id))
    if recipe == "engaged_not_activated":
        return sorted(f[(f.engagement > 0) & (f.activations == 0)].user_id)
    if recipe == "lapsed_buyers":
        return sorted(f[(f.orders >= 1) & (f.recency_days >= 3)].user_id)
    return sorted(f[f.orders >= 2].user_id)


def preview_audience(snap, recipe: str, purpose: str = "marketing_email", region: str = "ALL", override_reason: str | None = None) -> dict:
    """Who would be released, and what stands in the way. Gates, in order: data quality, trust, consent (by region rule), erasure requests.
    An override can bypass the data-quality and trust gates with a recorded reason. It can NEVER bypass consent or an erasure request."""
    members = audience_members(snap, recipe)
    cust = snap.customers.set_index("user_id")
    m = cust.reindex(members).dropna(subset=["region"]).reset_index().rename(columns={"index": "user_id"}) if members else pd.DataFrame(columns=["user_id", "region"])
    sup = m.user_id.map(subject_hash).isin(snap.suppressed) if len(m) else pd.Series(dtype=bool)
    suppressed = int(sup.sum())
    m = m[~sup] if len(m) else m
    regions = ["US", "CA"] if region == "ALL" else [region]
    m = m[m.region.isin(regions)] if len(m) else m
    ok = eligible_mask(m.reset_index(drop=True), purpose) if len(m) else pd.Series(dtype=bool)
    m = m.reset_index(drop=True)
    elig = m[ok.values] if len(m) else m
    excl = (m[~ok.values].assign(rule_id=lambda x: [rule_for(r, purpose) for r in x.region]).groupby(["rule_id", CONSENT_COL[purpose]]).size()
            .rename("customers").reset_index().rename(columns={CONSENT_COL[purpose]: "consent"}).to_dict("records")) if len(m) else []
    ev = snap.events[snap.events.user_id.isin(members)] if members else snap.events.iloc[0:0]
    share = ev.source.value_counts(normalize=True) if len(ev) else pd.Series(dtype=float)
    contrib = {str(s): snap.trust[str(s)]["score"] for s, v in share.items() if v >= 0.10 and str(s) in snap.trust}
    failing = {s: v for s, v in contrib.items() if v < snap.params.trust_gate}
    rel = snap.report["release"] if recipe == "activated_no_purchase" else None
    dq_blocked = bool(rel and rel["status"] == "BLOCKED")
    res = dict(recipe=recipe, audience=RECIPES[recipe]["label"], rule=RECIPES[recipe]["rule"], purpose=purpose, region=region, requested=len(members),
               suppressed_erased=suppressed, eligible=len(elig), excluded=excl, eligible_users=elig.user_id.tolist(),
               rule_ids=sorted({rule_for(r, purpose) for r in regions}),
               trust_gate=dict(threshold=snap.params.trust_gate, contributing_sources=contrib, failing_sources=failing, passed=not failing),
               data_quality=None if rel is None else dict(status=rel["status"], headline=rel["headline"], reasons=rel["reasons"], proven_phantom=rel["proven_phantom"]),
               override_reason=override_reason or None)
    bypass = bool(override_reason and override_reason.strip())
    if (dq_blocked or failing) and not bypass:
        res["status"] = "BLOCKED_BY_DATA_QUALITY" if dq_blocked else "BLOCKED_BY_TRUST_GATE"
        res["message"] = (rel["headline"] if dq_blocked else
                          f"Blocked: {sorted(failing)} score below the trust gate of {snap.params.trust_gate}. Resolve the open issues, or approve a documented override.")
    elif not len(elig):
        res["status"], res["message"] = "NO_ELIGIBLE_CUSTOMERS", "No customer in this audience may receive this purpose in this region (consent and region rules)."
    else:
        res["status"] = "READY"
        res["message"] = f"{len(elig):,} of {len(members):,} customers may be released." + (" Gate override recorded." if bypass and (dq_blocked or failing) else "")
    return res


def export_audience(wh, snap, recipe: str, purpose: str, region: str, actor: str, override_reason: str | None = None) -> dict:
    """Release an audience: re-checks every gate on the snapshot it is given, records exactly who was released, and audits it."""
    res = preview_audience(snap, recipe, purpose, region, override_reason)
    if res["status"] != "READY":
        return res
    eid = "EXP-" + uuid.uuid4().hex[:8]
    users = res["eligible_users"]
    cust = snap.customers.set_index("user_id")
    with wh.tx() as c:
        c.executemany("INSERT INTO audience_exports (export_id, ts, audience, purpose, region, user_id) VALUES (?,?,?,?,?,?)",
                      [(eid, now_ts(), res["audience"], purpose, region, u) for u in users])
        write_audit(c, "AUDIENCE_EXPORT_OVERRIDE" if res["override_reason"] and (res["trust_gate"]["failing_sources"] or (res["data_quality"] or {}).get("status") == "BLOCKED") else "AUDIENCE_EXPORT",
                    actor, None, dict(export_id=eid, audience=res["audience"], purpose=purpose, region=region, released=len(users), requested=res["requested"],
                                      override_reason=res["override_reason"]))
    df = pd.DataFrame(dict(user_id=users, region=[cust.region.get(u) for u in users], consent=[cust[CONSENT_COL[purpose]].get(u) for u in users],
                           rule_id=[rule_for(cust.region.get(u), purpose) for u in users]))
    return {**res, "status": "EXPORTED", "export_id": eid, "export_df": df}
