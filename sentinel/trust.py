"""Trust Score: one number per source that the copilot explains and the activation gate enforces."""
from __future__ import annotations

from . import config as C


def _clip(x: float) -> float:
    return max(0.0, min(100.0, x))


def status_of(score: float) -> str:
    return "GREEN" if score >= C.TRUST_GREEN else ("AMBER" if score >= C.TRUST_GATE else "RED")


def compute_trust(store) -> dict:
    led = store.ledger
    pii = store.pii
    users = store.users.set_index("user_id")
    out = {}
    for src in C.SOURCES:
        d = led[led.source == src]
        emitted, raw, bronze = int(d.emitted.sum()), int(d.raw.sum()), int(d.bronze.sum())
        loss = 1 - raw / max(emitted, 1)
        invalid = 1 - bronze / max(raw, 1)
        leak = pii["leak_events"].get(src, 0) / max(raw, 1)
        ids = store.raw[store.raw.source == src].user_id.dropna()
        unknown = float((users.consent_analytics.reindex(ids.unique()) == "unknown").mean()) if len(ids) else 0.0
        comp = dict(
            completeness=_clip(100 * (1 - loss / C.LOSS_ZERO_AT)),
            validity=_clip(100 * (1 - invalid / C.INVALID_ZERO_AT)),
            privacy=_clip(100 * (1 - leak / C.LEAK_ZERO_AT)),
            consent=_clip(100 * (1 - unknown / C.UNKNOWN_CONSENT_ZERO_AT)),
        )
        score = sum(C.TRUST_WEIGHTS[k] * v for k, v in comp.items())
        issues = [f"{i['incident_id']}: {i['cause']} ({i['lost']} events, {i['loss_pct']}%)"
                  for i in store.incidents if src in i["sources"]]
        drift = store.drift
        if len(drift):
            for r in drift[(drift.source == src) & (drift.severity == "error")].itertuples():
                issues.append(f"{r.drift_id}: {r.kind} on {r.event_type}.{r.field} ({r.events} events quarantined)")
        for a in store.alerts:
            if a["type"] == "CAPACITY" and a["source"] == src and a["severity"] != "CRITICAL":
                issues.append(a["message"])
        if pii["leak_events"].get(src):
            issues.append(f"PII leaked in free text: {pii['leak_events'][src]} events")
        out[src] = dict(score=round(score, 1), status=status_of(score),
                        components={k: round(v, 1) for k, v in comp.items()},
                        metrics=dict(emitted=emitted, landed_raw=raw, valid_bronze=bronze,
                                     loss_pct=round(100 * loss, 2), invalid_pct=round(100 * invalid, 2),
                                     leak_events=pii["leak_events"].get(src, 0)),
                        open_issues=issues)
    w = {s: out[s]["metrics"]["emitted"] for s in C.SOURCES}
    overall = sum(out[s]["score"] * w[s] for s in C.SOURCES) / sum(w.values())
    out["overall"] = dict(score=round(overall, 1), status=status_of(overall))
    return out
