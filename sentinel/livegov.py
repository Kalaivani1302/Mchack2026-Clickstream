"""Govern & protect on the LIVE warehouse: PII tagging, consent and region rules, "may I use this?", and data-subject requests (DSAR)."""
from __future__ import annotations

import json
import uuid

import pandas as pd

from . import governance
from .audit import subject_hash, write_audit
from .decide import consent_table
from .governance import POLICIES, PURPOSES
from .sqlutil import now_ts

CONSENT_COL = {p: f"consent_{p}" for p in PURPOSES}


def scan_pii(ls) -> dict:
    """Column-name rules plus value patterns over every landed payload (finds identifiers and personal data hiding in free text)."""
    raw = ls.raw
    if raw is None or raw.empty:
        return dict(findings=governance.scan_pii(pd.DataFrame(columns=["source", "event_type", "event_id", "payload"]))["findings"], leak_events={}, leak_event_ids={}, total_by_source={})
    return governance.scan_pii(raw)


def customers_frame(ls, now) -> pd.DataFrame:
    """One row per customer seen in the warehouse: region, activity, and the CURRENT consent state per purpose (effective-dated, never assumed)."""
    w = ls.raw.dropna(subset=["user_id"]).sort_values("ts")
    if w.empty:
        return pd.DataFrame(columns=["user_id", "region", "first_seen", "last_seen", "events"] + list(CONSENT_COL.values()))
    c = w.groupby("user_id").agg(region=("region", "last"), first_seen=("ts", "min"), last_seen=("ts", "max"), events=("event_id", "count")).reset_index()
    for p, col in CONSENT_COL.items():
        cs = consent_table(ls.st["consent"], now, p)
        c[col] = c.user_id.map(cs).fillna("unknown")
    return c


def eligible_mask(cust: pd.DataFrame, purpose: str) -> pd.Series:
    """Opt-in regions need 'granted'; opt-out regions allow anything except 'withdrawn'. Unknown never counts as consent where opt-in applies."""
    col = CONSENT_COL[purpose]
    ok = pd.Series(False, index=cust.index)
    for region, g in cust.groupby("region"):
        pol = POLICIES.get((region, purpose), dict(basis="opt_in"))
        ok.loc[g.index] = (g[col] == "granted") if pol["basis"] == "opt_in" else (g[col] != "withdrawn")
    return ok


def rule_for(region: str, purpose: str) -> str:
    return POLICIES.get((region, purpose), dict(rule_id="POL-DEFAULT"))["rule_id"]


def policy_matrix(cust: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for (reg, pur), pol in POLICIES.items():
        g = cust[cust.region == reg]
        ok = eligible_mask(g, pur) if len(g) else pd.Series(dtype=bool)
        rows.append(dict(region=reg, purpose=pur, rule_id=pol["rule_id"], basis=pol["basis"], rule=pol["cite"], customers=len(g),
                         eligible=int(ok.sum()), eligible_pct=round(100 * ok.mean(), 1) if len(g) else 0.0))
    return pd.DataFrame(rows)


def may_i_use(snap, dataset: str, purpose: str, region: str) -> dict:
    """The answer to "may I use this?" with a decision, the rule IDs, the counts and the conditions that apply."""
    dataset, purpose, region = dataset.lower(), purpose.lower(), region.upper()
    if purpose not in PURPOSES:
        return dict(error=f"unknown purpose '{purpose}'. Use one of {PURPOSES}")
    if (region, purpose) not in POLICIES:
        return dict(error=f"no policy for region '{region}'. Supported: US, CA")
    pol = POLICIES[(region, purpose)]
    cust = snap.customers
    cust = cust[(cust.region == region) & ~cust.user_id.map(subject_hash).isin(snap.suppressed)]
    ok = eligible_mask(cust, purpose) if len(cust) else pd.Series(dtype=bool)
    n, k = len(cust), int(ok.sum())
    excl = cust[~ok][CONSENT_COL[purpose]].value_counts().to_dict() if n else {}
    reasons, rules, conditions = [f"{pol['rule_id']}: {pol['cite']}"], [pol["rule_id"]], []
    leaks = sum(snap.pii["leak_events"].values())
    if dataset == "raw" and purpose != "analytics":
        decision = "DENY"
        reasons.append("POL-GEN-001: marketing and advertising must use the audience layer, never raw events (raw holds identifiers and can hold personal data in free text).")
        rules.append("POL-GEN-001")
    elif n == 0 or k == 0:
        decision = "DENY"
        reasons.append("No customer in this region has a valid basis for this purpose.")
    elif k < n:
        decision = "ALLOW_CONSENTED_ONLY"
        reasons.append(f"{n - k:,} of {n:,} {region} customers are excluded ({excl}).")
    else:
        decision = "ALLOW"
    if dataset == "raw" and leaks:
        conditions.append(f"Raw events contain personal data in free text ({leaks} events): redact before any use.")
    failing = {s: v for s, v in snap.trust.items() if s != "overall" and v["score"] < snap.params.trust_gate}
    if failing and decision != "DENY":
        conditions.append(f"Trust gate: {sorted(failing)} are below {snap.params.trust_gate}; audience export from them stays blocked until resolved.")
    return dict(dataset=dataset, purpose=purpose, region=region, decision=decision, reasons=reasons, rule_ids=rules, region_customers=n, eligible_customers=k,
                eligible_pct=round(100 * k / max(n, 1), 1), excluded_by_status=excl, conditions=conditions)


# ---- data-subject requests -------------------------------------------------------------------------------------------------------------
def _event_ids(conn, user_id: str) -> list[int]:
    return [r[0] for r in conn.execute("SELECT event_id FROM manifest WHERE user_id = ? UNION SELECT event_id FROM raw_events WHERE user_id = ? "
                                       "UNION SELECT event_id FROM kafka_log WHERE user_id = ?", (user_id, user_id, user_id)).fetchall()]


def _count(conn, sql: str, params=()) -> int:
    try:
        return int(conn.execute(sql, params).fetchone()[0])
    except Exception:
        return 0


def _in(conn, verb_sql: str, ids: list[int], chunk: int = 400) -> int:
    n = 0
    for i in range(0, len(ids), chunk):
        part = ids[i:i + chunk]
        cur = conn.execute(verb_sql.replace("(?)", "(" + ",".join("?" * len(part)) + ")"), part)
        n += max(getattr(cur, "rowcount", 0) or 0, 0)
    return n


def dsar_locate(wh, user_id: str) -> dict:
    """Where does this person's data live? Counts only: read-only, safe for an agent."""
    with wh.session() as c:
        ids = _event_ids(c, user_id)
        found = {"raw events": _count(c, "SELECT COUNT(*) FROM raw_events WHERE user_id = ?", (user_id,)),
                 "source manifest": _count(c, "SELECT COUNT(*) FROM manifest WHERE user_id = ?", (user_id,)),
                 "kafka log": _count(c, "SELECT COUNT(*) FROM kafka_log WHERE user_id = ?", (user_id,)),
                 "consent records": _count(c, "SELECT COUNT(*) FROM consent_log WHERE user_id = ?", (user_id,)),
                 "validated events": _count(c, "SELECT COUNT(*) FROM bronze_events WHERE user_id = ?", (user_id,)),
                 "quarantine": _count(c, "SELECT COUNT(*) FROM quarantine WHERE user_id = ?", (user_id,)),
                 "audience exports": _count(c, "SELECT COUNT(*) FROM audience_exports WHERE user_id = ?", (user_id,))}
        suppressed = _count(c, "SELECT COUNT(*) FROM suppressed_subjects WHERE subject_hash = ?", (subject_hash(user_id),)) > 0
    return dict(user_id=user_id, found=found, event_ids=len(ids), already_erased=suppressed, total=sum(found.values()))


def dsar_access(wh, user_id: str, actor: str) -> dict:
    """Data-subject ACCESS: everything held about the person, exportable as JSON. Audited (subject stored as a hash)."""
    loc = dsar_locate(wh, user_id)
    with wh.tx() as c:
        events = c.execute("SELECT event_id, event_ts, source, event_type, region, payload FROM raw_events WHERE user_id = ? ORDER BY event_ts", (user_id,)).fetchall()
        consent = c.execute("SELECT purpose, status, effective_at, region FROM consent_log WHERE user_id = ? ORDER BY effective_at", (user_id,)).fetchall()
        exp = dict(user_id=user_id,
                   consent=[dict(purpose=r[0], status=r[1], effective_at=str(r[2]), region=r[3]) for r in consent],
                   events=[dict(event_id=str(r[0]), ts=str(r[1]), source=r[2], event_type=r[3], region=r[4], payload=json.loads(r[5]) if r[5] else None) for r in events])
        write_audit(c, "DSAR_ACCESS", actor, user_id, dict(found=loc["found"]))
    return dict(user_id=user_id, action="access", status="COMPLETED_EXPORT", found=loc["found"], export=exp)


def dsar_delete(wh, user_id: str, actor: str, reason: str = "data-subject erasure request") -> dict:
    """Data-subject ERASURE: remove the person from every table, remember only a hash so the loader never lands them again, and write the audit."""
    before = dsar_locate(wh, user_id)
    with wh.tx() as c:
        ids = _event_ids(c, user_id)
        if ids:
            _in(c, "DELETE FROM gateway_attempts WHERE event_id IN (?)", ids)
            _in(c, "DELETE FROM bronze_events WHERE event_id IN (?)", ids)
        for t in ("raw_events", "kafka_log", "manifest", "consent_log", "quarantine", "bronze_events", "audience_exports"):
            c.execute(f"DELETE FROM {t} WHERE user_id = ?", (user_id,))
        c.execute("INSERT OR IGNORE INTO suppressed_subjects (subject_hash, suppressed_at, reason) VALUES (?,?,?)", (subject_hash(user_id), now_ts(), reason))
        write_audit(c, "DSAR_DELETE", actor, user_id, dict(removed=before["found"], reason=reason))
    after = dsar_locate(wh, user_id)
    return dict(user_id=user_id, action="delete", status="COMPLETED_ERASURE", found=before["found"], remaining={k: v for k, v in after["found"].items() if v}, suppressed=True)
