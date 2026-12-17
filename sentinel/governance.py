"""Module 3 - Govern & Protect: PII tagging, consent/region policy, may_i_use, DSAR."""
from __future__ import annotations

import hashlib
import re
from collections import Counter

import pandas as pd

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
PHONE_RE = re.compile(r"(?<!\d)(?:\+?1[-. ]?)?\(?\d{3}\)?[-. ]\d{3}[-. ]\d{4}(?!\d)")
NAME_RULES = [
    (re.compile(r"e?mail", re.I), "EMAIL", "direct_identifier"),
    (re.compile(r"phone|msisdn|mobile_no", re.I), "PHONE", "direct_identifier"),
    (re.compile(r"(first|last|full)_?name", re.I), "NAME", "direct_identifier"),
    (re.compile(r"address|postal|zip", re.I), "ADDRESS", "direct_identifier"),
    (re.compile(r"device_?id|idfa|gaid|cookie", re.I), "DEVICE_ID", "pseudonymous_identifier"),
]
ACTIONS = {
    "direct_identifier": "Tokenize/hash at Bronze, never propagate to Gold or audiences.",
    "pseudonymous_identifier": "Keep for identity resolution only; treat as personal data for DSAR.",
    "free_text_leak": "Redact at the gateway (regex) and notify the source owner; free text must not carry identifiers.",
}

# Illustrative demo policy matrix - NOT legal advice; replace with Legal-approved rules.
POLICIES = {
    ("US", "analytics"): dict(rule_id="POL-US-ANA-001", basis="opt_out", cite="US: implied consent unless user opts out"),
    ("US", "marketing_email"): dict(rule_id="POL-US-EML-001", basis="opt_out", cite="US (CAN-SPAM style): allowed unless opted out"),
    ("US", "ad_targeting"): dict(rule_id="POL-US-ADS-001", basis="opt_out", cite="US: allowed unless opted out"),
    ("CA", "analytics"): dict(rule_id="POL-CA-ANA-001", basis="opt_out", cite="CA: implied consent for first-party analytics"),
    ("CA", "marketing_email"): dict(rule_id="POL-CA-EML-001", basis="opt_in", cite="CA (CASL style): express opt-in required"),
    ("CA", "ad_targeting"): dict(rule_id="POL-CA-ADS-001", basis="opt_in", cite="CA: express opt-in required"),
}
PURPOSE_CONSENT_COL = {"analytics": "consent_analytics", "marketing_email": "consent_marketing", "ad_targeting": "consent_marketing"}
PURPOSES = ["analytics", "marketing_email", "ad_targeting"]


def mask(v: str) -> str:
    v = EMAIL_RE.sub(lambda m: m.group(0)[0] + "***@" + m.group(0).split("@")[1], v)
    return PHONE_RE.sub("***-***-" + "####", v)


def redact_text(v: str) -> str:
    return PHONE_RE.sub("[REDACTED_PHONE]", EMAIL_RE.sub("[REDACTED_EMAIL]", v))


def scan_pii(raw: pd.DataFrame) -> dict:
    """Tag PII by column name and by value regex. Returns findings + per-source leak counts."""
    hits: Counter = Counter()
    samples: dict = {}
    leak_events: dict[str, set] = {}
    total_by_source = raw.groupby("source").size().to_dict()
    for r in raw.itertuples(index=False):
        if not isinstance(r.payload, dict):
            continue
        for f, v in r.payload.items():
            if v is None:
                continue
            name_hit = next(((t, sev) for rx, t, sev in NAME_RULES if rx.search(f)), None)
            if name_hit:
                k = (r.source, r.event_type, f, name_hit[0], "column_name", name_hit[1])
                hits[k] += 1
                samples.setdefault(k, mask(str(v)))
            if isinstance(v, str) and ("@" in v or "-" in v or "." in v):
                t = "EMAIL" if EMAIL_RE.search(v) else ("PHONE" if PHONE_RE.search(v) else None)
                if t and not name_hit:
                    k = (r.source, r.event_type, f, t, "value_regex", "free_text_leak")
                    hits[k] += 1
                    samples.setdefault(k, mask(v))
                    leak_events.setdefault(r.source, set()).add(r.event_id)
    rows = [dict(source=k[0], event_type=k[1], field=k[2], pii_type=k[3], method=k[4], category=k[5], hits=n,
                 example_masked=samples[k], recommended_action=ACTIONS[k[5]]) for k, n in hits.items()]
    df = pd.DataFrame(rows).sort_values(["category", "hits"], ascending=[True, False]).reset_index(drop=True) \
        if rows else pd.DataFrame(columns=["source", "event_type", "field", "pii_type", "method", "category", "hits",
                                           "example_masked", "recommended_action"])
    return dict(findings=df, leak_events={s: len(v) for s, v in leak_events.items()},
                leak_event_ids={s: v for s, v in leak_events.items()}, total_by_source=total_by_source)


def evaluate_consent(users: pd.DataFrame, purpose: str, region: str) -> pd.DataFrame:
    pol = POLICIES[(region, purpose)]
    u = users[users.region == region]
    status = u[PURPOSE_CONSENT_COL[purpose]]
    eligible = (status == "granted") if pol["basis"] == "opt_in" else (status != "denied")
    return pd.DataFrame({"user_id": u.user_id.values, "region": region, "status": status.values,
                         "basis": pol["basis"], "eligible": eligible.values, "rule_id": pol["rule_id"]})


def policy_matrix(users: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for (reg, pur), pol in POLICIES.items():
        e = evaluate_consent(users, pur, reg)
        rows.append(dict(region=reg, purpose=pur, rule_id=pol["rule_id"], basis=pol["basis"], rule=pol["cite"],
                         users=len(e), eligible=int(e.eligible.sum()), eligible_pct=round(100 * e.eligible.mean(), 1)))
    return pd.DataFrame(rows)


def may_i_use(store, dataset: str, purpose: str, region: str) -> dict:
    """Answer 'may I use this?' with a decision, the rule IDs, counts and conditions."""
    dataset, purpose, region = dataset.lower(), purpose.lower(), region.upper()
    if purpose not in PURPOSES:
        return dict(error=f"unknown purpose '{purpose}'. Use one of {PURPOSES}")
    if (region, purpose) not in POLICIES:
        return dict(error=f"no policy for region '{region}'. Supported: US, CA")
    pol = POLICIES[(region, purpose)]
    users = store.users[~store.users.user_id.map(_hash).isin(store.suppressed)]
    ev = evaluate_consent(users, purpose, region)
    n, k = len(ev), int(ev.eligible.sum())
    excl = ev[~ev.eligible].status.value_counts().to_dict()
    conditions, reasons, rules = [], [f"{pol['rule_id']}: {pol['cite']}"], [pol["rule_id"]]
    leaks = store.pii["leak_events"]
    if dataset == "raw" and purpose != "analytics":
        decision = "DENY"
        reasons.append("POL-GEN-001: marketing/ad purposes must use the Gold/audience layer, never Raw "
                       "(Raw holds direct identifiers and free-text PII).")
        rules.append("POL-GEN-001")
    elif k == 0:
        decision = "DENY"
        reasons.append("No user in this region has a valid basis for this purpose.")
    elif k < n:
        decision = "ALLOW_CONSENTED_ONLY"
        reasons.append(f"{n - k} of {n} {region} users are excluded ({excl}).")
    else:
        decision = "ALLOW"
    if dataset == "raw" and sum(leaks.values()):
        conditions.append(f"Raw contains PII leaked in free text ({sum(leaks.values())} events); redact before use.")
    trust = {s: dict(score=v["score"], status=v["status"]) for s, v in store.trust.items() if s != "overall"}
    red = [s for s, v in trust.items() if v["score"] < 70]
    if red and decision != "DENY":
        conditions.append(f"Trust gate: sources {red} are below threshold 70 - audience export will be blocked until resolved.")
    return dict(dataset=dataset, purpose=purpose, region=region, decision=decision, reasons=reasons, rule_ids=rules,
                region_users=n, eligible_users=k, eligible_pct=round(100 * k / max(n, 1), 1),
                excluded_by_status=excl, conditions=conditions, trust=trust)


def _hash(user_id: str) -> str:
    return hashlib.sha256(user_id.encode()).hexdigest()[:16]


def run_dsar(store, user_id: str, action: str = "access", requested_by: str = "privacy-officer") -> dict:
    """Resolve identity across tables; export ('access') or erase ('delete'); write an audit record."""
    import json
    action = action.lower()
    if action not in ("access", "delete"):
        return dict(error="action must be 'access' or 'delete'")
    u = store.users[store.users.user_id == user_id]
    if u.empty:
        return dict(error=f"user '{user_id}' not found")
    email = u.iloc[0].email
    loc = {
        "users (CDP profile)": len(u),
        "raw events": int((store.raw.user_id == user_id).sum()),
        "quarantine": int((store.quarantine.user_id == user_id).sum()) if len(store.quarantine) else 0,
        "bronze events": int((store.bronze.user_id == user_id).sum()),
        "gold events": int((store.gold.user_id == user_id).sum()),
        "audience exports": sum(user_id in e["user_ids"] for e in store.exports),
        "free-text/loyalty email mentions": int(sum(
            1 for p in store.raw[store.raw.user_id == user_id].payload
            if isinstance(p, dict) and any(isinstance(v, str) and email.lower() in v.lower() for v in p.values()))),
    }
    rep = dict(user_id=user_id, action=action, found=loc, regions=[u.iloc[0].region],
               consent=dict(marketing=u.iloc[0].consent_marketing, analytics=u.iloc[0].consent_analytics))
    if action == "access":
        ev = store.raw[store.raw.user_id == user_id]
        rep["export"] = json.loads(json.dumps(dict(
            profile=u.drop(columns=["rollout", "persona"], errors="ignore").iloc[0].to_dict(),
            events=[dict(event_id=r.event_id, ts=str(r.ts), source=r.source, event_type=r.event_type, payload=r.payload)
                    for r in ev.itertuples(index=False)]), default=str))
        rep["status"] = "COMPLETED_EXPORT"
    else:
        store.raw = store.raw[store.raw.user_id != user_id].reset_index(drop=True)
        store.users = store.users[store.users.user_id != user_id].reset_index(drop=True)
        store.replay_buffers = {k: (b[b.user_id != user_id].reset_index(drop=True) if b is not None and len(b) else b)
                                for k, b in store.replay_buffers.items()}   # erased users must never be replayed
        store.exports = [{**e, "user_ids": frozenset(e["user_ids"] - {user_id})} for e in store.exports]
        store.suppressed.add(_hash(user_id))
        store.invalidate(raw_changed=True)
        rep["after"] = dict(raw=int((store.raw.user_id == user_id).sum()), gold=int((store.gold.user_id == user_id).sum()))
        rep["status"] = "COMPLETED_ERASURE"
    store.audit.append(dict(ts=pd.Timestamp.utcnow().isoformat(), action=f"DSAR_{action.upper()}",
                            subject_hash=_hash(user_id), requested_by=requested_by, locations=loc,
                            status=rep["status"]))
    return rep
