"""Module 4 - Discover & Act: sessions, funnels, segments, consent- and trust-gated export."""
from __future__ import annotations

import numpy as np
import pandas as pd
from scipy.optimize import linear_sum_assignment
from sklearn.cluster import KMeans
from sklearn.preprocessing import StandardScaler

from . import config as C

STEPS = ["menu_view", "add_to_cart", "checkout_start", "order_complete"]


def sessionize(df: pd.DataFrame, gap_min: int = C.SESSION_GAP_MIN) -> pd.DataFrame:
    df = df.sort_values(["user_id", "ts"]).copy()
    new = (df.user_id != df.user_id.shift()) | (df.ts.diff() > pd.Timedelta(minutes=gap_min))
    df["session_id"] = df.user_id + "-" + new.cumsum().astype(str)
    return df


def build_gold(bronze: pd.DataFrame) -> pd.DataFrame:
    """Gold = identified users only, sessionised. Direct identifiers never reach this layer."""
    return sessionize(bronze[bronze.user_id.notna()])


def funnel(gold: pd.DataFrame, source: str | None = None) -> pd.DataFrame:
    g = gold if source is None else gold[gold.source == source]
    g = g[g.event_type.isin(STEPS)]
    first = g.pivot_table(index="session_id", columns="event_type", values="ts", aggfunc="min")
    for s in STEPS:
        if s not in first:
            first[s] = pd.NaT
    reached = first[STEPS[0]].notna()
    rows, prev_n, first_n = [], None, None
    for i, s in enumerate(STEPS):
        if i:
            reached = reached & first[s].notna() & (first[s] >= first[STEPS[i - 1]])
        n = int(reached.sum())
        first_n = n if first_n is None else first_n
        rows.append(dict(step=s, sessions=n, pct_of_start=round(100 * n / max(first_n, 1), 1),
                         step_conversion=None if prev_n is None else round(100 * n / max(prev_n, 1), 1),
                         drop_off=None if prev_n is None else prev_n - n))
        prev_n = n
    return pd.DataFrame(rows)


def funnel_distortion(store) -> pd.DataFrame:
    """Expected (source counters) vs landed (Bronze) per funnel step: how loss distorts the funnel."""
    led = store.ledger
    d = led[led.event_type.isin(STEPS)].groupby(["source", "event_type"])[["emitted", "bronze"]].sum().reset_index()
    d["missing_pct"] = (100 * (d.emitted - d.bronze) / d.emitted.clip(lower=1)).round(2)
    out = []
    for src, g in d.groupby("source"):
        g = g.set_index("event_type")
        for a, b in (("add_to_cart", "checkout_start"), ("checkout_start", "order_complete")):
            exp = g.emitted[b] / max(g.emitted[a], 1)
            got = g.bronze[b] / max(g.bronze[a], 1)
            out.append(dict(source=src, step=f"{a}->{b}", true_conversion_pct=round(100 * exp, 1),
                            measured_conversion_pct=round(100 * got, 1),
                            distortion_pts=round(100 * (got - exp), 1)))
    return pd.DataFrame(out)


def user_features(store) -> pd.DataFrame:
    g = store.gold.copy()
    g["usd"] = np.where(g.event_type == "order_complete", g.order_value.fillna(0) * g.currency.map(C.FX_TO_USD).fillna(1), 0.0)
    g["is_order"] = g.event_type == "order_complete"
    g["breakfast"] = g.ts.dt.hour.between(5, 10)
    g["mobile"] = g.source == "mobile_app"
    now = g.ts.max()
    f = g.groupby("user_id").agg(last_ts=("ts", "max"), sessions=("session_id", "nunique"), events=("event_id", "count"),
                                 orders=("is_order", "sum"), monetary=("usd", "sum"),
                                 breakfast_share=("breakfast", "mean"), mobile_share=("mobile", "mean")).reset_index()
    f["recency_days"] = ((now - f.last_ts).dt.total_seconds() / 86400).round(2)
    f["orders"] = f.orders.astype(int)
    return f.merge(store.users[["user_id", "region"]], on="user_id", how="left").drop(columns="last_ts")


_NAMERS = {
    "Loyal high-value": lambda z: z["monetary"] + z["orders"],
    "Lapsed customers": lambda z: z["recency_days"] - 0.5 * z["monetary"],
    "Breakfast regulars": lambda z: 2 * z["breakfast_share"] - z["recency_days"],
    "Occasional lunch/dinner": lambda z: -z["breakfast_share"] - z["monetary"] - z["recency_days"] * 0.2,
}


def segment_users(feats: pd.DataFrame, k: int = 4, seed: int = C.SEED) -> pd.DataFrame:
    cols = ["recency_days", "orders", "monetary", "sessions", "breakfast_share"]
    X = StandardScaler().fit_transform(feats[cols])
    km = KMeans(n_clusters=k, n_init=10, random_state=seed).fit(X)
    f = feats.copy()
    f["cluster"] = km.labels_
    cent = pd.DataFrame(km.cluster_centers_, columns=cols)
    names = list(_NAMERS)[:k]
    cost = np.array([[-_NAMERS[n](cent.iloc[c]) for n in names] for c in range(k)])
    ri, ci = linear_sum_assignment(cost)
    label = {int(r): names[c] for r, c in zip(ri, ci)}
    f["segment"] = f.cluster.map(label)
    return f


def describe_segments(seg: pd.DataFrame) -> pd.DataFrame:
    d = seg.groupby("segment").agg(users=("user_id", "count"), avg_recency_days=("recency_days", "mean"),
                                   avg_orders=("orders", "mean"), avg_spend_usd=("monetary", "mean"),
                                   breakfast_share=("breakfast_share", "mean")).round(2).reset_index()
    return d.sort_values("users", ascending=False)


RECIPES = {
    "lapsed_breakfast": dict(label="Lapsed breakfast customers",
                             rule="recency_days >= 3 and breakfast_share >= 0.6 and orders >= 1"),
    "high_value": dict(label="High-value loyal customers", rule="orders >= 4 and monetary >= 60"),
    "cart_abandoners": dict(label="Frequent browsers, no orders", rule="sessions >= 3 and orders == 0"),
}


def build_segment(feats: pd.DataFrame, recipe: str) -> pd.DataFrame:
    if recipe not in RECIPES:
        raise KeyError(f"unknown recipe '{recipe}'. Available: {list(RECIPES)}")
    return feats.query(RECIPES[recipe]["rule"])


def export_audience(store, user_ids, name: str, purpose: str = "marketing_email", region: str = "ALL",
                    dry_run: bool = False, override_reason: str | None = None) -> dict:
    """The activation gate: trust gate + consent/region policy + DSAR suppression, all audited."""
    from .governance import evaluate_consent
    ids = set(user_ids)
    users = store.users[store.users.user_id.isin(ids)]
    suppressed = users[users.user_id.map(_h).isin(store.suppressed)]
    users = users.drop(suppressed.index)
    regions = ["US", "CA"] if region == "ALL" else [region]
    ev = pd.concat([evaluate_consent(users, purpose, r) for r in regions], ignore_index=True)
    eligible = ev[ev.eligible]
    excluded = ev[~ev.eligible].groupby(["status", "rule_id"]).size().rename("users").reset_index()

    gold = store.gold[store.gold.user_id.isin(ids)]
    share = gold.source.value_counts(normalize=True)
    contrib = [str(s) for s, v in share.items() if v >= 0.10]
    scores = {s: store.trust[s]["score"] for s in contrib}
    failing = {s: v for s, v in scores.items() if v < C.TRUST_GATE}
    gate = dict(threshold=C.TRUST_GATE, contributing_sources=scores, failing_sources=failing, passed=not failing)

    res = dict(audience=name, purpose=purpose, region=region, requested=len(ids), eligible=len(eligible),
               suppressed_dsar=len(suppressed), excluded=excluded.to_dict("records"), trust_gate=gate,
               rule_ids=sorted(ev.rule_id.unique().tolist()))
    if failing and not override_reason:
        res["status"] = "BLOCKED_BY_TRUST_GATE"
        res["message"] = (f"Export blocked: source(s) {sorted(failing)} are below the trust threshold "
                          f"{C.TRUST_GATE}. Resolve open incidents (see Validate & Heal) or approve a documented override.")
        return res
    if eligible.empty:
        res["status"] = "NO_ELIGIBLE_USERS"
        res["message"] = "No users in this segment are permitted for this purpose and region."
        return res
    res["status"] = "DRY_RUN_OK" if dry_run else "EXPORTED"
    res["override_reason"] = override_reason
    if not dry_run:
        store.exports.append(dict(audience=name, purpose=purpose, region=region,
                                  user_ids=frozenset(eligible.user_id), ts=pd.Timestamp.utcnow().isoformat()))
        store.audit.append(dict(ts=pd.Timestamp.utcnow().isoformat(), action="AUDIENCE_EXPORT", audience=name,
                                purpose=purpose, region=region, exported=len(eligible),
                                excluded=int(len(ev) - len(eligible)), override=override_reason))
        res["export_df"] = eligible[["user_id", "region", "status", "rule_id"]].reset_index(drop=True)
    return res


def _h(user_id: str) -> str:
    import hashlib
    return hashlib.sha256(user_id.encode()).hexdigest()[:16]
