"""Decision layer: is the KPI safe to act on, who is really in the audience, and may it be released?"""
from __future__ import annotations

import math

import pandas as pd

from . import config as C
from .governance import POLICIES
from .journey import CONTRACTS, POINTS_PER_UNIT, registry
from .schema import run_validation


def live_bronze(st: dict, reg=None, coerce_rules: dict | None = None):
    """Warehouse landing -> Bronze. Dedupes by event_id (idempotent merge) and validates against the contracts."""
    reg = reg or registry()
    wh = st["warehouse"].sort_values("landed_at").drop_duplicates("event_id")
    cols = sorted({p for s in reg._hist.values() for p in s[-1]["properties"]})
    return run_validation(wh, reg, coerce_rules or {}, bronze_cols=cols, envelope_required=("user_id",), check_event_id=True)


def _pairs(act: pd.DataFrame, orders: pd.DataFrame) -> pd.DataFrame:
    a = act[["user_id", "offer_id", "ts"]].dropna(subset=["user_id", "offer_id"])
    o = orders[["user_id", "offer_id", "ts"]].dropna(subset=["user_id", "offer_id"])
    m = a.merge(o, on=["user_id", "offer_id"], how="left", suffixes=("", "_o"))
    m["bought"] = m.ts_o.notna() & (m.ts_o >= m.ts)
    return m.groupby(["user_id", "offer_id"]).agg(activated_at=("ts", "min"), bought=("bought", "any")).reset_index()


def _sets(bronze: pd.DataFrame, man: pd.DataFrame):
    b = (bronze[bronze.event_type == "offer_activated"], bronze[bronze.event_type == "order_completed"])
    m = (man[man.event_type == "offer_activated"], man[man.event_type == "order_completed"])
    return b, m


def offer_conversion(bronze, man, rec: dict, quarantine: pd.DataFrame, target: float = 0.30) -> dict:
    """Reported conversion, the range it could truly lie in given unavailable events, and whether a decision is safe."""
    (ba, bo), (ma, mo) = _sets(bronze, man)
    rep = _pairs(ba, bo)
    truth = _pairs(ma, mo)
    n = len(rep)
    reported = float(rep.bought.mean()) if n else None
    exact = float(truth.bought.mean()) if len(truth) else None
    led = rec["ledger"]
    unavailable = int(led[led.event_type == "order_completed"][["missing", "pending"]].sum().sum())   # late events have landed, so they are available
    unavailable += int((quarantine.event_type == "order_completed").sum()) if len(quarantine) else 0
    lower = reported
    upper = None if reported is None else min(1.0, (rep.bought.sum() + unavailable) / max(n, 1))
    if reported is None:
        status, msg = "INSUFFICIENT_EVIDENCE", "No activations have landed yet, so conversion cannot be computed."
    elif unavailable == 0:
        status = "SAFE_PASS" if reported >= target else "SAFE_FAIL"
        msg = f"All expected events are accounted for. Conversion is {reported:.1%} against a {target:.0%} target."
    elif lower >= target:
        status, msg = "SAFE_PASS", f"Even the worst case ({lower:.1%}) meets the {target:.0%} target."
    elif upper < target:
        status, msg = "SAFE_FAIL", f"Even the best case ({upper:.1%}) misses the {target:.0%} target."
    else:
        status = "NOT_SAFE_TO_DECIDE"
        msg = (f"Reported {reported:.1%} is below the {target:.0%} target, but {unavailable} order event(s) are missing, pending or "
               f"quarantined, so the true value lies between {lower:.1%} and {upper:.1%}. The verdict could flip.")
    return dict(target=target, reported=reported, lower=lower, upper=upper, exact_from_manifest=exact,
                unavailable_order_events=unavailable, activations=n, status=status, message=msg)


def activated_no_purchase(bronze, man, now, window_s: int) -> dict:
    """Audience: offer activated, no purchase within the conversion window. Compared with the manifest truth."""
    (ba, bo), (ma, mo) = _sets(bronze, man)
    cutoff = pd.Timestamp(now) - pd.Timedelta(seconds=window_s)

    def members(a, o):
        a = a[a.ts <= cutoff]
        r = _pairs(a, o)
        return r[~r.bought]

    wh_m, truth_m = members(ba, bo), members(ma, mo)
    key = lambda d: set(zip(d.user_id, d.offer_id))
    phantom, missed = key(wh_m) - key(truth_m), key(truth_m) - key(wh_m)
    wh_m = wh_m.assign(phantom=[k in phantom for k in zip(wh_m.user_id, wh_m.offer_id)])
    return dict(members=wh_m, truth_count=len(truth_m), phantom=phantom, missed=missed)


def consent_table(consent: pd.DataFrame, at, purpose: str) -> pd.Series:
    c = consent[(consent.purpose == purpose) & (consent.effective_at <= pd.Timestamp(at))].sort_values("effective_at")
    return c.groupby("user_id").status.last()


def release_status(bronze, man, st: dict, rec: dict, quarantine: pd.DataFrame, now, window_s: int,
                   purpose: str = "marketing_email", freshness_s: int = 300) -> dict:
    """Ready / Warning / Blocked, with evidence. Blocks only when open issues could change who is in the audience."""
    ap = activated_no_purchase(bronze, man, now, window_s)
    m = ap["members"]
    users = set(m.user_id)
    q = quarantine[quarantine.event_type.isin(["order_completed", "offer_activated"])] if len(quarantine) else quarantine
    suspect = users & set(q.user_id.dropna()) if len(q) else set()
    at_risk = {u for u, _ in ap["phantom"]} | suspect
    reasons = []
    if at_risk:
        reasons.append(f"{len(at_risk)} of {len(users)} members may be present only because their purchase or activation events are "
                       f"missing or quarantined ({len({u for u, _ in ap['phantom']})} proven against the source manifest).")
    s = rec["summary"]
    if s["missing"] or s["pending"]:
        reasons_w = f"{s['missing']} missing and {s['pending']} pending events are unresolved."
    else:
        reasons_w = None
    wh = st["warehouse"]
    lag = (pd.Timestamp(now) - wh.landed_at.max()).total_seconds() if len(wh) else None
    stale = lag is not None and lag > freshness_s and len(man) and man.ts.max() > wh.landed_at.max()
    region = bronze.dropna(subset=["user_id"]).sort_values("ts").groupby("user_id").region.last()
    cs = consent_table(st["consent"], now, purpose)
    rows = []
    for u in sorted(users):
        reg = region.get(u, "US")
        pol = POLICIES.get((reg, purpose), dict(rule_id="POL-DEFAULT", basis="opt_in"))
        status = cs.get(u, "unknown")
        ok = (status == "granted") if pol["basis"] == "opt_in" else (status != "withdrawn")
        rows.append(dict(user_id=u, region=reg, consent=status, rule_id=pol["rule_id"], eligible=ok))
    cdf = pd.DataFrame(rows, columns=["user_id", "region", "consent", "rule_id", "eligible"])
    excluded = cdf[~cdf.eligible].groupby(["rule_id", "consent"]).size().rename("users").reset_index() if len(cdf) else cdf
    if not len(users) and not len(man) and not len(wh):
        status, head = "NO_DATA", "No data has landed yet."
    elif at_risk:
        status, head = "BLOCKED", "Blocked: open data issues could change who is in this audience."
    elif reasons_w or stale:
        status, head = "WARNING", "Warning: unresolved data issues do not change this audience's membership, but metrics are provisional."
        if reasons_w:
            reasons.append(reasons_w)
        if stale:
            reasons.append(f"Warehouse looks stale: last landing {int(lag)}s ago while newer source events exist.")
    else:
        status, head = "READY", "Ready: data is reconciled, valid, fresh and consent-checked."
    elig = cdf[cdf.eligible] if len(cdf) else cdf
    return dict(status=status, headline=head, reasons=reasons, members=len(users), at_risk=len(at_risk),
                proven_phantom=len({u for u, _ in ap["phantom"]}), truth_members=ap["truth_count"],
                excluded_consent=excluded.to_dict("records") if len(excluded) else [],
                eligible=len(elig), eligible_users=elig.user_id.tolist() if len(elig) else [], purpose=purpose, window_s=window_s)


def loyalty_integrity(bronze: pd.DataFrame, now, grace_s: int) -> dict:
    """Orders and points credits come from different systems; every member order needs exactly one correct credit."""
    o = bronze[bronze.event_type == "order_completed"].dropna(subset=["order_id"]).drop_duplicates("order_id")
    o = o[o.user_id.notna()]
    c = bronze[bronze.event_type == "loyalty_points_credited"].dropna(subset=["order_id"])
    due = o[(pd.Timestamp(now) - o.ts).dt.total_seconds() > grace_s]
    expected_pts = lambda t: math.floor(float(t) * POINTS_PER_UNIT)
    cnt = c.groupby("order_id").size()
    no_credit = due[~due.order_id.isin(cnt.index)]
    owed = int(sum(expected_pts(t) for t in no_credit.order_total.dropna()))
    dup_orders = cnt[cnt > 1]
    extra = int(c[c.order_id.isin(dup_orders.index)].sort_values("ts").groupby("order_id").apply(lambda g: g.points.iloc[1:].sum(), include_groups=False).sum()) if len(dup_orders) else 0
    orphan = c[~c.order_id.isin(o.order_id)]
    mm = c.drop_duplicates("order_id")[["order_id", "points"]].merge(o[["order_id", "order_total"]], on="order_id")
    mism = mm[mm.points != mm.order_total.map(expected_pts)]
    return dict(orders_checked=len(due), orders_without_credit=len(no_credit), points_owed=owed,
                duplicate_credits=int(len(dup_orders)), points_over_credited=extra, credits_without_order=len(orphan),
                points_mismatch=len(mism), sample_missing=no_credit.order_id.head(5).tolist())
