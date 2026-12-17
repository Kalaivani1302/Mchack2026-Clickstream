"""Event Loss Radar: reconcile DISTINCT event IDs across source -> gateway -> Kafka -> warehouse.

Expected side = the SDK/CDP audit manifest (IDs of every event a source generated).
Landed side   = what each stage actually holds. Classifies every expected event as
landed / delayed (after a grace period) / pending / missing, finds duplicates, locates the stage where an event
disappeared, attributes a cause from independent evidence, and values affected orders.
"""
from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path

import numpy as np
import pandas as pd

from . import config as C
from .journey import CONSEQUENCE, HIGH_RISK_TYPES, SOURCE_TRUSTED, affected

MAN_COLS = ["source", "event_id", "event_type", "ts", "user_id", "region", "amount", "currency", "order_id", "offer_id", "campaign_id", "channel", "message_id"]
ATT_COLS = ["request_id", "event_id", "event_type", "source", "status", "note", "ts_attempt"]

CAUSES = {
    "RATE_LIMIT": ("API gateway rate limit (HTTP 429)", "Raise the gateway quota for this key, enable SDK retry with back-off and jitter, then replay from the SDK queue."),
    "PAYLOAD_TOO_LARGE": ("Payload over the gateway size cap (HTTP 413)", "Split or compress the payload at the source; requests cannot be replayed unchanged."),
    "MALFORMED_PAYLOAD": ("Malformed request rejected by the gateway (HTTP 400)", "Fix the serializer at the source and add contract tests."),
    "AUTH_FAILURE": ("Request rejected: invalid API key (HTTP 401)", "Rotate or repair the API key configuration."),
    "GATEWAY_REJECT_UNATTRIBUTED": ("Gateway rejected requests it could not attribute to event IDs (400/413)", "Inspect gateway rejects for this source; fix the sender."),
    "UNDELIVERED_IN_SDK_QUEUE": ("Events generated but never accepted; still in the sender's retry queue", "Check connectivity and back-off settings; replay the SDK queue."),
    "EVENT_ID_COLLISION": ("Two different events share one event id", "Fix the id generator (use shard + counter ids); an id reused by a different event makes one of them invisible to idempotent replay and to reconciliation."),
    "KAFKA_UNAVAILABLE": ("The gateway could not write the event to Kafka (HTTP 503)", "Check the Kafka credentials, produce limits and cluster health. Clients retry safely: the same event id is idempotent."),
    "SINK_DROP": ("Kafka accepted the events but the warehouse sink never landed them", "Restart the sink connector and re-consume the missing offset ranges from Kafka."),
}


def _read_jsonl(path) -> list:
    p = Path(path)
    if not p.exists():
        return []
    out = []
    for line in p.read_text().splitlines():
        if line.strip():
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                pass                      # torn final line while the server is writing
    return out


def _ts(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s, utc=True, errors="coerce").dt.tz_convert(None)


def load_live(data_dir) -> dict:
    d = Path(data_dir)
    man = pd.DataFrame(_read_jsonl(d / "manifest.jsonl"), columns=MAN_COLS)
    man["ts"] = _ts(man.ts)
    att = pd.DataFrame(_read_jsonl(d / "attempts.jsonl"), columns=ATT_COLS)
    att["ts_attempt"] = _ts(att.ts_attempt)
    kaf = pd.DataFrame([dict(event_id=r["event"]["event_id"], event_type=r["event"]["event_type"], source=r["event"].get("source"),
                             user_id=r["event"].get("user_id"), partition=r["partition"], offset=r["offset"], ts_kafka=r["ts_kafka"])
                        for r in _read_jsonl(d / "kafka.jsonl")],
                       columns=["event_id", "event_type", "source", "user_id", "partition", "offset", "ts_kafka"])
    kaf["ts_kafka"] = _ts(kaf.ts_kafka)
    wh = pd.DataFrame([dict(event_id=r["event"]["event_id"], event_type=r["event"]["event_type"], source=r["event"].get("source"),
                            user_id=r["event"].get("user_id"), region=r["event"].get("region"), ts=r["event"]["ts"],
                            payload=r["event"].get("payload"), partition=r["partition"], offset=r["offset"],
                            landed_at=r["landed_at"], landing_id=r["landing_id"])
                       for r in _read_jsonl(d / "warehouse.jsonl")],
                      columns=["event_id", "event_type", "source", "user_id", "region", "ts", "payload", "partition", "offset",
                               "landed_at", "landing_id"])
    wh["ts"], wh["landed_at"] = _ts(wh.ts), _ts(wh.landed_at)
    con = pd.DataFrame(_read_jsonl(d / "consent.jsonl"), columns=["user_id", "region", "purpose", "status", "effective_at"])
    con["effective_at"] = _ts(con.effective_at)
    return dict(manifest=man, attempts=att, kafka=kaf, warehouse=wh, consent=con)


def _now(now) -> pd.Timestamp:
    return pd.Timestamp(now) if now is not None else pd.Timestamp.now("UTC").tz_localize(None)


def _cause_for(row, unattributed_sources) -> tuple[str, str]:
    if not row.gw_ok:
        s = row.last_status
        if pd.notna(s):
            code = {429: "RATE_LIMIT", 413: "PAYLOAD_TOO_LARGE", 400: "MALFORMED_PAYLOAD", 401: "AUTH_FAILURE", 503: "KAFKA_UNAVAILABLE"}.get(int(s), "GATEWAY_REJECT_UNATTRIBUTED")
            return "gateway", code
        return "gateway", ("GATEWAY_REJECT_UNATTRIBUTED" if row.source in unattributed_sources else "UNDELIVERED_IN_SDK_QUEUE")
    if not row.kafka_ok:
        return "kafka", "SINK_DROP"
    return "warehouse", "SINK_DROP"


def reconcile(st: dict, now=None, grace_s: int = 60, quotas: dict | None = None) -> dict:
    now = _now(now)
    raw_man = st["manifest"]
    clash_ids = raw_man.groupby("event_id").filter(lambda g: len(g[["event_type", "user_id", "ts", "source"]].astype(str).drop_duplicates()) > 1) if len(raw_man) else raw_man
    man = raw_man.drop_duplicates("event_id").copy()
    att, kaf, wh = st["attempts"], st["kafka"], st["warehouse"]
    ok_ids = set(att.loc[att.status == 200, "event_id"].dropna())
    last = att.dropna(subset=["event_id"]).sort_values("ts_attempt").groupby("event_id").status.last()
    wf = wh.groupby("event_id").agg(landed_at=("landed_at", "min"), wh_rows=("landing_id", "nunique"))
    ev = man.assign(gw_ok=man.event_id.isin(ok_ids), kafka_ok=man.event_id.isin(set(kaf.event_id)))
    ev = ev.merge(wf, left_on="event_id", right_index=True, how="left")
    ev["landed_at"] = pd.to_datetime(ev.landed_at)
    ev["last_status"] = ev.event_id.map(last)
    ev["wh_rows"] = ev.wh_rows.fillna(0).astype(int)
    ev["landed"] = ev.landed_at.notna() & (ev.landed_at <= now)
    ev["age_s"] = (now - ev.ts).dt.total_seconds()
    acc = att[att.status == 200].groupby("event_id").ts_attempt.min()          # pipeline delay is measured from gateway acceptance,
    acc = acc.to_dict()
    ev["accepted_at"] = pd.to_datetime(ev.event_id.map(lambda i: acc.get(i)))                                 # not from the (possibly old) client timestamp
    ev["lateness_s"] = (ev.landed_at - ev.accepted_at.fillna(ev.ts)).dt.total_seconds()
    ev["state"] = np.select(
        [ev.landed & (ev.lateness_s <= grace_s), ev.landed & (ev.lateness_s > grace_s),
         ev.landed_at.notna() & ~ev.landed, (~ev.landed) & (ev.age_s <= grace_s)],
        ["landed", "delayed", "pending", "pending"], default="missing")
    unattr = set(att[att.event_id.isna() & att.status.isin([400, 413])].source.dropna())
    ev["stage_lost"], ev["cause"] = None, None
    miss = ev.state == "missing"
    if miss.any():
        res = ev[miss].apply(lambda r: _cause_for(r, unattr), axis=1, result_type="expand")
        ev.loc[miss, "stage_lost"], ev.loc[miss, "cause"] = res[0], res[1]

    LCOLS = ["source", "event_type", "expected", "gateway", "kafka", "landed", "delayed", "missing", "pending", "duplicated"]
    g = ev.groupby(["source", "event_type"])
    ledger = pd.DataFrame(columns=LCOLS).astype({c: int for c in LCOLS[2:]}) if ev.empty else g.agg(expected=("event_id", "count"), gateway=("gw_ok", "sum"), kafka=("kafka_ok", "sum"),
                   landed=("state", lambda s: int((s == "landed").sum())), delayed=("state", lambda s: int((s == "delayed").sum())),
                   missing=("state", lambda s: int((s == "missing").sum())), pending=("state", lambda s: int((s == "pending").sum())),
                   duplicated=("wh_rows", lambda s: int((s > 1).sum()))).reset_index()
    if not ev.empty:
        ledger["gateway"], ledger["kafka"] = ledger.gateway.astype(int), ledger.kafka.astype(int)
    unexpected = int((~wh.event_id.isin(set(man.event_id))).sum())

    incidents = []
    for (src, stage, cause), d in ev[miss].groupby(["source", "stage_lost", "cause"]):
        ets = sorted(d.event_type.unique())
        exp_same = int(ev[(ev.source == src) & ev.event_type.isin(ets)].shape[0])
        label, action = CAUSES[cause]
        evidence = _evidence(cause, src, d, att, kaf, quotas)
        if cause == "RATE_LIMIT" and "recommended_quota" in evidence:
            action = (f"Raise the gateway quota for {src} from {evidence.get('configured_quota', '?')} to at least "
                      f"{evidence['recommended_quota']} events/min (peak demand {evidence['peak_demand_per_min']}/min), "
                      f"then replay the {len(d)} undelivered events from the SDK queue.")
        val = _value(d, src)
        incidents.append(dict(
            incident_id="INC-" + hashlib.sha1(f"{src}|{stage}|{cause}".encode()).hexdigest()[:5], source=src, stage=stage,
            cause_code=cause, cause=label, events=len(d), expected=exp_same, loss_pct=round(100 * len(d) / max(exp_same, 1), 1),
            event_types=ets, window_start=d.ts.min(), window_end=d.ts.max(), evidence=evidence, action=action,
            sample_event_ids=d.event_id.head(5).tolist(), affected=affected(ets),
            consequence=" ".join(CONSEQUENCE[e] for e in ets if e in CONSEQUENCE),
            severity="HIGH" if set(ets) & HIGH_RISK_TYPES else "MEDIUM",
            by_channel={str(k): int(v) for k, v in d.channel.value_counts().items()} if d.channel.notna().any() else {}, **val))
    if len(clash_ids):
        cid = sorted(clash_ids.event_id.unique())
        label, action = CAUSES["EVENT_ID_COLLISION"]
        incidents.append(dict(
            incident_id="INC-" + hashlib.sha1(b"collision").hexdigest()[:5], source="all", stage="source", cause_code="EVENT_ID_COLLISION", cause=label,
            events=len(cid), expected=int(len(raw_man)), loss_pct=round(100 * len(cid) / max(len(raw_man), 1), 1),
            event_types=sorted(clash_ids.event_type.unique()), window_start=clash_ids.ts.min(), window_end=clash_ids.ts.max(),
            evidence=dict(colliding_ids=len(cid), sources=sorted(clash_ids.source.unique())), action=action, sample_event_ids=cid[:5],
            affected=affected(clash_ids.event_type.unique()), consequence="One event of each pair is invisible: the other was kept as if it were the same event.",
            severity="HIGH", reporting_value_at_risk=None, unverified_value=None))
    dl = ev[ev.state == "delayed"]
    if len(dl):
        incidents.append(dict(
            incident_id="INC-" + hashlib.sha1(b"delayed").hexdigest()[:5], source="all", stage="warehouse", cause_code="LATE_ARRIVAL",
            cause="Events landed after the grace period", events=len(dl), expected=int(len(ev)), loss_pct=round(100 * len(dl) / max(len(ev), 1), 1),
            event_types=sorted(dl.event_type.unique()), window_start=dl.ts.min(), window_end=dl.ts.max(),
            evidence=dict(max_lateness_s=int(dl.lateness_s.max()), grace_s=grace_s),
            action="Check sink lag; treat metrics for this window as provisional until all events land.",
            sample_event_ids=dl.event_id.head(5).tolist(), affected=affected(dl.event_type.unique()),
            consequence="Dashboards were temporarily understated; the events have since landed.", severity="INFO",
            reporting_value_at_risk=None, unverified_value=None))
    dup = ev[ev.wh_rows > 1]
    if len(dup):
        infl = _value(dup.assign(_x=1), "mixed", extra_copies=True)
        incidents.append(dict(
            incident_id="INC-" + hashlib.sha1(b"dup").hexdigest()[:5], source="all", stage="warehouse", cause_code="DUPLICATE_DELIVERY",
            cause="At-least-once redelivery created duplicate rows", events=len(dup), expected=int(len(ev)),
            loss_pct=round(100 * len(dup) / max(len(ev), 1), 1), event_types=sorted(dup.event_type.unique()),
            window_start=dup.ts.min(), window_end=dup.ts.max(), evidence=dict(extra_rows=int((dup.wh_rows - 1).sum())),
            action="Deduplicate by event_id at Bronze (idempotent merge); counts and sums are inflated until then.",
            sample_event_ids=dup.event_id.head(5).tolist(), affected=affected(dup.event_type.unique()),
            consequence="Orders and revenue are double counted.", severity="HIGH" if "order_completed" in set(dup.event_type) else "MEDIUM",
            **infl))
    incidents.sort(key=lambda i: ({"HIGH": 0, "MEDIUM": 1, "INFO": 2}[i["severity"]], -i["events"]))
    summary = dict(expected=int(len(ev)), landed=int((ev.state == "landed").sum()), delayed=int((ev.state == "delayed").sum()),
                   pending=int((ev.state == "pending").sum()), missing=int(miss.sum()),
                   duplicated=int((ev.wh_rows > 1).sum()), unexpected=unexpected, grace_s=grace_s, now=now)
    return dict(ledger=ledger, incidents=incidents, summary=summary, events=ev)


def _evidence(cause, src, d, att, kaf, quotas) -> dict:
    if cause in ("RATE_LIMIT", "PAYLOAD_TOO_LARGE", "MALFORMED_PAYLOAD", "AUTH_FAILURE"):
        a = att[(att.source == src) & att.event_id.isin(d.event_id)]
        ev = dict(gateway_status_counts={int(k): int(v) for k, v in a.groupby("status").event_id.nunique().items()})
        if cause == "RATE_LIMIT":
            x = att[(att.source == src) & att.event_id.notna()].assign(m=lambda t: t.ts_attempt.dt.floor("min"))
            hot = set(x[x.status == 429].m)                       # demand is judged in the minutes that were actually throttled
            x = x[x.m.isin(hot)]
            peak = int(x.groupby("m").event_id.nunique().max()) if len(x) else 0
            q = (quotas or {}).get(src)
            ev.update(peak_demand_per_min=peak, recommended_quota=math.ceil(peak * C.RECOMMENDED_HEADROOM))
            if q:
                ev.update(configured_quota=int(q), peak_vs_quota_pct=round(100 * peak / q))
        return ev
    if cause == "SINK_DROP":
        k = kaf[kaf.event_id.isin(d.event_id)].sort_values(["partition", "offset"])
        ranges = []
        for p, g in k.groupby("partition"):
            offs = g.offset.tolist()
            start = prev = offs[0]
            for o in offs[1:] + [None]:
                if o is None or o != prev + 1:
                    ranges.append(f"p{p}:{start}-{prev}")
                    start = o
                prev = o if o is not None else prev
        return dict(partitions=sorted(int(p) for p in k.partition.unique()), missing_offsets=int(len(k)), ranges=ranges[:6])
    return {}


def _value(d: pd.DataFrame, src: str, extra_copies: bool = False) -> dict:
    o = d[(d.event_type == "order_completed") & d.amount.notna()]
    if o.empty:
        return dict(reporting_value_at_risk=None, unverified_value=None)
    usd = o.amount * o.currency.map(C.FX_TO_USD).fillna(1.0)
    if extra_copies:
        usd = usd * (o.wh_rows - 1)
    trusted = o.source.map(lambda s: SOURCE_TRUSTED.get(s, False))
    return dict(reporting_value_at_risk=round(float(usd[trusted].sum()), 2) if trusted.any() else None,
                unverified_value=round(float(usd[~trusted].sum()), 2) if (~trusted).any() else None)
