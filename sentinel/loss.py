"""Module 1 - Collect & Verify: stage ledger, loss localisation, cause attribution."""
from __future__ import annotations

import hashlib
import math

import pandas as pd

from . import config as C
from .lineage import impact_for_event_types

CAUSES = {
    429: ("RATE_LIMIT", "Gateway rate limit (HTTP 429)",
          "Raise the rate-limit plan for this source or enable SDK retry with exponential back-off; "
          "request a replay from the SDK/CDP buffer for the affected window."),
    413: ("PAYLOAD_TOO_LARGE", f"Payload exceeds the {C.GATEWAY_PAYLOAD_CAP_KB}KB gateway cap (HTTP 413)",
          "Split or compress large payloads at the source, or raise the cap for this route; "
          "affected orders are under-reported until fixed."),
    400: ("MALFORMED_PAYLOAD", "Malformed payload rejected by the gateway (HTTP 400)",
          "Fix the serializer at the source; add contract tests to CI."),
}


def build_ledger(store) -> pd.DataFrame:
    """Wide ledger: one row per source x event_type x hour with a count per stage."""
    k = ["source", "event_type", "hour"]
    parts = {
        "emitted": store.emitted.set_index(k).n,
        "gateway": store.gateway_log[store.gateway_log.status == 200].set_index(k).n,
        "kafka": store.kafka_produced.set_index(k).n,
    }
    for name, df in (("raw", store.raw), ("bronze", store.bronze), ("gold", store.gold)):
        d = df.assign(hour=df.ts.dt.floor("h"))
        parts[name] = d.groupby(k).size()
    led = pd.concat(parts, axis=1).fillna(0).astype(int).reset_index()
    return led.sort_values(k).reset_index(drop=True)


def waterfall(ledger: pd.DataFrame, source: str | None = None, event_type: str | None = None) -> pd.DataFrame:
    d = ledger
    if source:
        d = d[d.source == source]
    if event_type:
        d = d[d.event_type == event_type]
    tot = d[list(C.STAGES)].sum()
    rows, prev = [], None
    for s in C.STAGES:
        n = int(tot[s])
        drop = 0 if prev is None else prev - n
        note = C.EXPECTED_FILTERS.get((C.STAGES[C.STAGES.index(s) - 1], s), "") if prev is not None else ""
        rows.append(dict(stage=s, events=n, dropped=drop,
                         pct_of_emitted=round(100 * n / max(int(tot["emitted"]), 1), 2), note=note))
        prev = n
    return pd.DataFrame(rows)


def detect_offset_gaps(raw: pd.DataFrame, min_gap: int = C.MIN_GAP_EVENTS) -> pd.DataFrame:
    """Per Kafka partition, find missing offset ranges in what landed in Raw."""
    out = []
    for p, g in raw.sort_values(["kafka_partition", "kafka_offset"]).groupby("kafka_partition"):
        off = g.kafka_offset.to_numpy()
        ts = g.ts.to_numpy()
        d = off[1:] - off[:-1] - 1
        for i in (d >= min_gap).nonzero()[0]:
            out.append(dict(partition=int(p), start_offset=int(off[i]) + 1, end_offset=int(off[i + 1]) - 1,
                            missing=int(d[i]), after_ts=pd.Timestamp(ts[i]), before_ts=pd.Timestamp(ts[i + 1])))
    return pd.DataFrame(out, columns=["partition", "start_offset", "end_offset", "missing", "after_ts", "before_ts"])


def _windows(g: pd.DataFrame, a: str, b: str) -> list[dict]:
    """Burst windows: consecutive eligible hours whose loss ratio exceeds BURST_RATIO."""
    g = g[g[a] >= C.MIN_HOURLY_VOLUME].sort_values("hour")
    wins, cur = [], None
    for r in g.itertuples(index=False):
        prev, nxt = getattr(r, a), getattr(r, b)
        lost = max(prev - nxt, 0)
        flagged = lost / prev >= C.BURST_RATIO and lost >= C.BURST_MIN_LOST
        if flagged:
            if cur is None:
                cur = dict(start=r.hour, end=r.hour + pd.Timedelta(hours=1), expected=0, lost=0)
            cur["end"] = r.hour + pd.Timedelta(hours=1)
            cur["expected"] += prev
            cur["lost"] += lost
        elif cur is not None:
            wins.append(cur)
            cur = None
    if cur is not None:
        wins.append(cur)
    return wins


def _local_findings(ledger: pd.DataFrame) -> list[dict]:
    out = []
    for (src, et), g in ledger.groupby(["source", "event_type"]):
        for a, b in C.TRANSITIONS:
            if (a, b) in C.EXPECTED_FILTERS or (a, b) == ("kafka", "raw"):
                continue  # kafka->raw is localised from partition offset gaps instead (source-agnostic)
            tot_prev, tot_lost = int(g[a].sum()), int((g[a] - g[b]).clip(lower=0).sum())
            if tot_prev == 0 or tot_lost == 0:
                continue
            frac_hours = ((g[a] - g[b]) > 0).mean()
            if tot_lost / tot_prev >= C.CHRONIC_PCT and frac_hours >= 0.5:
                out.append(dict(source=src, event_type=et, transition=f"{a}->{b}", kind="chronic",
                                start=g.hour.min(), end=g.hour.max() + pd.Timedelta(hours=1),
                                expected=tot_prev, lost=tot_lost))
                continue
            for w in _windows(g, a, b):
                if w["lost"] >= C.INCIDENT_MIN_LOST:
                    out.append(dict(source=src, event_type=et, transition=f"{a}->{b}", kind="burst", **w))
    return out


def _attribute(f: dict, store, gaps: pd.DataFrame) -> dict:
    a, b = f["transition"].split("->")
    s, e = f["start"], f["end"]
    ev: dict = {}
    if a == "emitted":
        gl = store.gateway_log
        sub = gl[(gl.source == f["source"]) & (gl.event_type == f["event_type"]) & (gl.hour >= s) & (gl.hour < e)
                 & (gl.status != 200)]
        by = sub.groupby("status").n.sum().sort_values(ascending=False)
        if by.empty:
            return dict(cause_code="UNKNOWN", cause="No gateway rejections explain the gap", confidence=0.2,
                        evidence={}, action="Check SDK delivery counters and client-side drops.")
        code = int(by.index[0])
        c, label, action = CAUSES.get(code, ("GATEWAY_REJECT", f"Gateway returned HTTP {code}", "Inspect gateway logs."))
        share = float(by.iloc[0]) / max(f["lost"], 1)
        return dict(cause_code=c, cause=label, confidence=round(min(0.99, 0.5 + 0.5 * min(share, 1)), 2),
                    evidence=dict(gateway_status_counts={int(k): int(v) for k, v in by.items()},
                                  explained_share=round(min(share, 1), 3)), action=action)
    if a == "kafka":
        ov = gaps[(gaps.after_ts < e) & (gaps.before_ts > s)] if len(gaps) else gaps
        if ov.empty:
            return dict(cause_code="UNKNOWN", cause="Loss between Kafka and Raw with no offset gap",
                        confidence=0.3, evidence={}, action="Inspect sink connector errors and DLQ.")
        parts = sorted(ov.partition.unique().tolist())
        return dict(cause_code="KAFKA_SINK_GAP",
                    cause=f"Kafka->BigQuery sink skipped offsets on partitions {parts}",
                    confidence=0.9,
                    evidence=dict(partitions=parts, missing_offsets=int(ov.missing.sum()),
                                  ranges=[f"p{r.partition}:{r.start_offset}-{r.end_offset}" for r in ov.head(4).itertuples()]),
                    action="Restart/redeploy the sink connector and re-consume the missing offset ranges from Kafka "
                           "(retention permitting); add a lag/offset-gap alert.")
    if a == "raw":
        q = store.quarantine
        sub = q[(q.source == f["source"]) & (q.event_type == f["event_type"]) & (q.ts >= s) & (q.ts < e)]
        by = sub.groupby(["reason_code", "field"]).size().sort_values(ascending=False)
        if by.empty:
            return dict(cause_code="UNKNOWN", cause="Unexplained Raw->Bronze loss", confidence=0.2, evidence={},
                        action="Inspect Bronze model logs.")
        (rc, fld), n = by.index[0], int(by.iloc[0])
        return dict(cause_code=f"SCHEMA_{rc}", cause=f"Schema validation rejected events: {rc} on '{fld}'",
                    confidence=round(min(0.99, 0.5 + 0.5 * min(n / max(f["lost"], 1), 1)), 2),
                    evidence=dict(reason_breakdown={f"{k[0]}:{k[1]}": int(v) for k, v in by.items()}),
                    action="Review the proposed schema fix in Validate & Heal; approve to replay quarantined events.")
    return dict(cause_code="UNKNOWN", cause="Unclassified", confidence=0.1, evidence={}, action="Investigate manually.")


def _kafka_incidents(store, gaps: pd.DataFrame) -> list[dict]:
    """One incident per contiguous time window of offset gaps, with per-source/type breakdown from the ledger."""
    if gaps.empty:
        return []
    g = gaps.sort_values("after_ts")
    wins, cur = [], None
    for r in g.itertuples(index=False):
        s, e = r.after_ts.floor("h"), r.before_ts.ceil("h")
        if cur and s <= cur["end"] + pd.Timedelta(hours=1):
            cur["end"] = max(cur["end"], e)
            cur["gaps"].append(r)
        else:
            if cur:
                wins.append(cur)
            cur = dict(start=s, end=e, gaps=[r])
    wins.append(cur)
    led, out = store.ledger, []
    for w in wins:
        sub = led[(led.hour >= w["start"]) & (led.hour < w["end"])]
        by = sub.groupby(["source", "event_type"])[["kafka", "raw"]].sum().reset_index()
        by["lost"] = (by.kafka - by.raw).clip(lower=0)
        by = by[by.lost > 0]
        lost, expected = int(by.lost.sum()), int(sub.kafka.sum())
        parts = sorted({int(x.partition) for x in w["gaps"]})
        missing = int(sum(x.missing for x in w["gaps"]))
        out.append(dict(
            source="all", sources=sorted(by.source.unique().tolist()), transition="kafka->raw", kind="burst",
            start=w["start"], end=w["end"], expected=expected, lost=lost, cause_code="KAFKA_SINK_GAP",
            cause=f"Kafka->BigQuery sink skipped offsets on partitions {parts}",
            confidence=round(min(0.99, 0.6 + 0.39 * min(missing, lost) / max(missing, lost, 1)), 2),
            evidence=dict(partitions=parts, missing_offsets=missing, ledger_lost=lost,
                          ranges=[f"p{x.partition}:{x.start_offset}-{x.end_offset}" for x in w["gaps"][:4]]),
            action="Restart/redeploy the sink connector and re-consume the missing offset ranges from Kafka "
                   "(retention permitting); add a lag/offset-gap alert.",
            breakdown=[dict(event_type=r.event_type, source=r.source, expected=int(r.kafka), lost=int(r.lost))
                       for r in by.itertuples()]))
    return out


def _enrich_rate_limit(inc: dict, store) -> None:
    """A rate limit is a quota: show configured limit vs peak demand and the quota that would have prevented loss."""
    src = inc["source"]
    ld = store.gateway_load
    w = ld[(ld.source == src) & (ld.hour >= inc["start"]) & (ld.hour < inc["end"])]
    limit = int(store.gateway_limits.get(src, 0))
    peak = int(w.peak_rpm.max()) if len(w) else 0
    rec = math.ceil(peak * C.RECOMMENDED_HEADROOM)
    inc["evidence"].update(configured_limit_per_min=limit, peak_demand_per_min=peak,
                           peak_vs_limit_pct=round(100 * peak / max(limit, 1)), recommended_limit_per_min=rec)
    inc["action"] = (f"Raise the API gateway rate-limit policy for {src} from {limit} to at least {rec} requests/min "
                     f"(peak demand {peak}/min), enable SDK retry with exponential back-off and jitter, and replay the "
                     f"{inc['lost']:,} rejected events from the SDK/CDP retry queue.")


def _merge_evidence(into: dict, other: dict) -> None:
    """Sum count-dicts so an incident's evidence covers every event type it groups."""
    for key in ("gateway_status_counts", "reason_breakdown"):
        if key in other:
            tgt = into.setdefault(key, {})
            for k, v in other[key].items():
                tgt[k] = tgt.get(k, 0) + v


def detect_incidents(store) -> list[dict]:
    """Group per-event-type findings into incidents (same source, transition, cause, overlapping window)."""
    gaps = detect_offset_gaps(store.raw)
    findings = []
    for f in _local_findings(store.ledger):
        f.update(_attribute(f, store, gaps))
        findings.append(f)
    findings.sort(key=lambda f: (f["source"], f["transition"], f["cause_code"], f["kind"], f["start"]))
    incidents: list[dict] = []
    for f in findings:
        for inc in incidents:
            if (inc["source"], inc["transition"], inc["cause_code"], inc["kind"]) == \
               (f["source"], f["transition"], f["cause_code"], f["kind"]) and f["start"] <= inc["end"] + pd.Timedelta(hours=12) \
               and f["end"] >= inc["start"] - pd.Timedelta(hours=12):
                inc["start"], inc["end"] = min(inc["start"], f["start"]), max(inc["end"], f["end"])
                inc["expected"] += f["expected"]; inc["lost"] += f["lost"]
                inc["breakdown"].append({k: f[k] for k in ("event_type", "expected", "lost")})
                inc["confidence"] = max(inc["confidence"], f["confidence"])
                _merge_evidence(inc["evidence"], f["evidence"])
                break
        else:
            incidents.append({**{k: f[k] for k in ("source", "transition", "kind", "start", "end", "expected", "lost",
                                                   "cause_code", "cause", "confidence", "evidence", "action")},
                              "sources": [f["source"]],
                              "breakdown": [{k: f[k] for k in ("event_type", "expected", "lost")}]})
    incidents += _kafka_incidents(store, gaps)
    for inc in incidents:
        gs = inc["evidence"].get("gateway_status_counts")
        if gs:
            inc["evidence"]["explained_share"] = round(min(1.0, sum(gs.values()) / max(inc["lost"], 1)), 3)
        if inc["cause_code"] == "RATE_LIMIT":
            _enrich_rate_limit(inc, store)
    for inc in incidents:
        # Stable id from the incident signature, so approvals/audit survive re-detection after fixes.
        sig = f"{inc['source']}|{inc['transition']}|{inc['cause_code']}|{inc['kind']}"
        inc["incident_id"] = "INC-" + hashlib.sha1(sig.encode()).hexdigest()[:5]
    for inc in incidents:
        inc["loss_pct"] = round(100 * inc["lost"] / max(inc["expected"], 1), 2)
        inc["event_types"] = sorted({b["event_type"] for b in inc["breakdown"]})
        inc["impact"] = impact_for_event_types(inc["event_types"])
        inc["severity"] = "HIGH" if inc["loss_pct"] >= 10 or inc["lost"] >= 1000 else "MEDIUM"
    return sorted(incidents, key=lambda x: -x["lost"])


def capacity_report(store) -> pd.DataFrame:
    """Gateway quota headroom per source: the leading indicator for rate-limit loss."""
    rows = []
    gl = store.gateway_log
    for src, limit in store.gateway_limits.items():
        ld = store.gateway_load[store.gateway_load.source == src].copy()
        ld["saturation"] = ld.peak_rpm / max(limit, 1)
        hot = ld[ld.saturation > C.HEADROOM_WARN].sort_values("hour")
        rej = gl[(gl.source == src) & (gl.status == 429)]
        first_loss = rej.hour.min() if len(rej) else pd.NaT
        first_warn = hot.hour.min() if len(hot) else pd.NaT
        peak = int(ld.peak_rpm.max()) if len(ld) else 0
        rows.append(dict(
            source=src, limit_per_min=int(limit), peak_demand_per_min=peak,
            peak_saturation_pct=round(100 * peak / max(limit, 1)), hours_over_80pct=int(len(hot)),
            first_warning=first_warn, first_rejection=first_loss,
            warning_lead_hours=(None if pd.isna(first_warn) or pd.isna(first_loss)
                                else int(round((first_loss - first_warn).total_seconds() / 3600))),
            recommended_limit_per_min=math.ceil(peak * C.RECOMMENDED_HEADROOM)))
    return pd.DataFrame(rows)


def proactive_alerts(store) -> list[dict]:
    """Alerts raised BEFORE business users are affected: capacity warnings, then open incidents."""
    out = []
    for r in store.capacity.itertuples():
        if r.hours_over_80pct:
            lead = (f" That is {int(r.warning_lead_hours)}h before the first rejected event." if r.warning_lead_hours and r.warning_lead_hours > 0 else "")
            out.append(dict(severity="WARNING" if not pd.notna(r.first_rejection) else "CRITICAL", source=r.source, type="CAPACITY",
                            first_seen=r.first_warning,
                            message=f"{r.source}: gateway quota {r.limit_per_min}/min peaked at {r.peak_saturation_pct}% "
                                    f"({r.peak_demand_per_min}/min); first above 80% on {pd.Timestamp(r.first_warning):%a %d %b %H:%M}.{lead} "
                                    f"Recommended quota: {r.recommended_limit_per_min}/min.",
                            lead_time_hours=r.warning_lead_hours))
    for i in store.incidents:
        if i["severity"] == "HIGH":
            out.append(dict(severity="CRITICAL", source=i["source"], type="INCIDENT", first_seen=i["start"],
                            message=f"{i['incident_id']}: {i['cause']} - {i['lost']:,} events ({i['loss_pct']}%).", lead_time_hours=None))
    return out


# ---------------- loss fixes: human-approved replays ----------------
def propose_loss_fix(store, incident_id: str) -> dict:
    inc = next((i for i in store.incidents if i["incident_id"] == incident_id), None)
    if inc is None:
        return dict(error=f"unknown incident {incident_id}")
    base = dict(fix_id=f"FIX-{incident_id}", incident_id=incident_id, cause_code=inc["cause_code"],
                requires_approval=True, events_affected=inc["lost"])
    if inc["cause_code"] == "RATE_LIMIT":
        buf = store.replay_buffers.get("rate_limit")
        n = int(len(buf)) if buf is not None else 0
        ev = inc["evidence"]
        return {**base, "action": "raise_quota_and_replay", "source": inc["source"], "recoverable": n > 0,
                "from_limit": ev["configured_limit_per_min"], "to_limit": ev["recommended_limit_per_min"], "replay_events": n,
                "description": f"Raise {inc['source']} gateway quota {ev['configured_limit_per_min']} -> {ev['recommended_limit_per_min']} req/min "
                               f"and replay {n:,} rejected events from the SDK/CDP retry queue.",
                "risk": "low: replay is idempotent by event_id and keeps original timestamps; higher quota raises gateway/Kafka load",
                "owner": "api-platform (gateway) + data-engineering"}
    if inc["cause_code"] == "KAFKA_SINK_GAP":
        buf = store.replay_buffers.get("kafka_gap")
        n = int(len(buf)) if buf is not None else 0
        ev = inc["evidence"]
        return {**base, "action": "reconsume_offsets", "recoverable": n > 0, "replay_events": n,
                "description": f"Restart the sink connector and re-consume {n:,} events from offset ranges "
                               f"{ev['ranges'][:2]}... on partitions {ev['partitions']}.",
                "risk": "low: idempotent (dedupe by event_id); only possible within Kafka retention",
                "owner": "streaming-platform"}
    if inc["cause_code"].startswith("SCHEMA_"):
        return {**base, "action": "see_drift_fixes", "recoverable": False,
                "description": "Resolved through the schema fixes in Validate & Heal.", "risk": "n/a", "owner": "data-engineering"}
    return {**base, "action": "escalate", "recoverable": False,
            "description": inc["action"], "risk": "none (no data change)",
            "owner": f"{inc['source']} platform team"}


def _append_raw(store, rows: pd.DataFrame) -> None:
    from .generator import assign_partition
    rows = rows.copy()
    if "kafka_offset" not in rows:
        rows["kafka_partition"] = assign_partition(rows)
        nxt = store.raw.groupby("kafka_partition").kafka_offset.max().add(1).to_dict()
        rows["kafka_offset"] = rows.groupby("kafka_partition").cumcount() + rows.kafka_partition.map(lambda p: nxt.get(p, 0))
    store.raw = pd.concat([store.raw, rows[store.raw.columns]], ignore_index=True)


def apply_loss_fix(store, fix: dict) -> dict:
    if not fix.get("recoverable"):
        store.audit.append(dict(ts=pd.Timestamp.utcnow().isoformat(), action="ESCALATION", fix_id=fix["fix_id"],
                                detail=fix["description"], owner=fix["owner"]))
        return dict(fix_id=fix["fix_id"], action=fix["action"], recovered=0, status="escalated")
    key = "rate_limit" if fix["action"] == "raise_quota_and_replay" else "kafka_gap"
    buf = store.replay_buffers.get(key)
    n = 0 if buf is None else len(buf)
    if n:
        before = len(store.raw)
        _append_raw(store, buf)
        if key == "rate_limit":
            store.gateway_limits[fix["source"]] = fix["to_limit"]
            g = buf.assign(hour=buf.ts.dt.floor("h")).groupby(["source", "event_type", "hour"]).size().rename("n").reset_index()
            gl, kp = store.gateway_log, store.kafka_produced
            for r in g.itertuples(index=False):
                m = (gl.source == r.source) & (gl.event_type == r.event_type) & (gl.hour == r.hour)
                gl.loc[m & (gl.status == 429), "n"] -= r.n
                hit = m & (gl.status == 200)
                if hit.any():
                    gl.loc[hit, "n"] += r.n
                else:
                    gl.loc[len(gl)] = [r.source, r.event_type, r.hour, 200, r.n]
                km = (kp.source == r.source) & (kp.event_type == r.event_type) & (kp.hour == r.hour)
                if km.any():
                    kp.loc[km, "n"] += r.n
                else:
                    kp.loc[len(kp)] = [r.source, r.event_type, r.hour, r.n]
            store.gateway_log = gl[gl.n > 0].reset_index(drop=True)
        store.replay_buffers[key] = buf.iloc[0:0]
    store.invalidate(raw_changed=True)
    res = dict(fix_id=fix["fix_id"], action=fix["action"], recovered=int(n), status="applied+replayed")
    store.replay_log.append(res)
    store.audit.append({**res, "ts": pd.Timestamp.utcnow().isoformat(), "action": "LOSS_FIX_APPLIED", "fix_action": fix["action"]})
    return res


def business_impact(store) -> dict:
    """Translate loss into business terms: events, orders and estimated reporting value at risk (not proven lost revenue)."""
    led = store.ledger
    em, raw = int(led.emitted.sum()), int(led.raw.sum())
    orders = led[led.event_type == "order_complete"]
    miss_orders = int(orders.emitted.sum() - orders.raw.sum())
    g = store.gold
    o = g[g.event_type == "order_complete"]
    avg = float((o.order_value.fillna(0) * o.currency.map(C.FX_TO_USD).fillna(1)).mean()) if len(o) else 0.0
    return dict(emitted=em, landed_raw=raw, missing_events=em - raw, missing_pct=round(100 * (em - raw) / max(em, 1), 2),
                missing_orders=miss_orders, avg_order_usd=round(avg, 2), est_revenue_at_risk_usd=round(miss_orders * avg, 2),
                quarantined=len(store.quarantine))
