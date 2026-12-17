"""Trust Score for the LIVE warehouse: one number per source that the gate enforces and the monitor tracks over time.

completeness 35% (expected events that landed) + validity 30% (landed events that passed the contract) + privacy 20% (no personal data leaking
into free text) + consent 15% (customers with a recorded consent state). Green from 85, the activation gate is 70.
"""
from __future__ import annotations

import pandas as pd

from . import config as C
from .trust import status_of


def _clip(x: float) -> float:
    return max(0.0, min(100.0, float(x)))


def compute_live_trust(ls, rec: dict, pii: dict, drift: pd.DataFrame | None = None) -> dict:
    ev, wh, q = rec["events"], ls.st["warehouse"].drop_duplicates("event_id"), ls.quarantine
    known = set(ls.st["consent"].user_id)
    out, sources = {}, sorted(set(ev.source) | set(wh.source))
    for src in sources:
        e = ev[ev.source == src]
        exp, miss = len(e), int((e.state == "missing").sum())
        landed = int((wh.source == src).sum())
        inval = int((q.source == src).sum()) if len(q) else 0
        leak = int(pii["leak_events"].get(src, 0))
        users = wh[wh.source == src].user_id.dropna().unique()
        unknown = float(sum(u not in known for u in users) / len(users)) if len(users) else 0.0
        comp = dict(completeness=_clip(100 * (1 - (miss / max(exp, 1)) / C.LOSS_ZERO_AT)),
                    validity=_clip(100 * (1 - (inval / max(landed, 1)) / C.INVALID_ZERO_AT)),
                    privacy=_clip(100 * (1 - (leak / max(landed, 1)) / C.LEAK_ZERO_AT)),
                    consent=_clip(100 * (1 - unknown / C.UNKNOWN_CONSENT_ZERO_AT)))
        score = sum(C.TRUST_WEIGHTS[k] * v for k, v in comp.items())
        issues = [f"{i['incident_id']}: {i['cause']} ({i['events']} events, {i['loss_pct']}%)" for i in rec["incidents"] if i["source"] == src]
        if drift is not None and len(drift):
            issues += [f"{r.drift_id}: {r.kind} on {r.event_type}.{r.field} ({r.events} events)" for r in drift[drift.source == src].itertuples()]
        if leak:
            issues.append(f"Personal data found in free text: {leak} events")
        out[src] = dict(score=round(score, 1), status=status_of(score), components={k: round(v, 1) for k, v in comp.items()},
                        metrics=dict(expected=exp, missing=miss, landed=landed, quarantined=inval, leak_events=leak,
                                     loss_pct=round(100 * miss / max(exp, 1), 2), invalid_pct=round(100 * inval / max(landed, 1), 2),
                                     unknown_consent_pct=round(100 * unknown, 1)), open_issues=issues)
    w = {s: max(out[s]["metrics"]["expected"], 1) for s in out}
    overall = sum(out[s]["score"] * w[s] for s in out) / max(sum(w.values()), 1) if out else 0.0
    out["overall"] = dict(score=round(overall, 1), status=status_of(overall) if out else "RED")
    return out


def failing_sources(trust: dict, gate: float = C.TRUST_GATE) -> dict:
    return {s: v["score"] for s, v in trust.items() if s != "overall" and v["score"] < gate}
