"""The monitor agent: watches the warehouse on a schedule, keeps the trust history, and raises one alert per distinct problem.

It only OBSERVES and NOTIFIES. It never changes data. Alerts are de-duplicated by signature (a problem that is still open is not re-announced),
and resolve themselves when the problem goes away. A webhook (Slack, Teams or any JSON endpoint) can be notified of new alerts.
"""
from __future__ import annotations

import json
import urllib.request
import uuid

from .audit import write_audit
from .sqlutil import now_ts


class WebhookNotifier:
    """Posts {"text": ..., "alert": {...}} as JSON: the shape Slack and Teams incoming webhooks accept. Failures never break the monitor."""

    def __init__(self, url: str, timeout: float = 5.0):
        self.url, self.timeout = url, timeout
        self.sent, self.errors = 0, 0

    def __call__(self, alert: dict) -> bool:
        body = json.dumps({"text": f"[{alert['severity']}] {alert['title']}", "alert": {k: alert[k] for k in ("alert_id", "kind", "severity", "title")}}).encode()
        try:
            req = urllib.request.Request(self.url, data=body, headers={"Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(req, timeout=self.timeout):
                self.sent += 1
                return True
        except Exception:
            self.errors += 1
            return False


class PagerDutyNotifier:
    """Triggers a PagerDuty incident (Events API v2) for new alerts at or above `min_severity`. Lower severities are skipped, not failed.

    The alert signature is the dedup_key, so PagerDuty never opens a second incident for the same problem. Failures never break the monitor.
    """
    URL = "https://events.pagerduty.com/v2/enqueue"
    RANK = {"LOW": 0, "MEDIUM": 1, "HIGH": 2, "CRITICAL": 3}
    PD_SEVERITY = {"LOW": "info", "MEDIUM": "warning", "HIGH": "error", "CRITICAL": "critical"}

    def __init__(self, routing_key: str, min_severity: str = "HIGH", url: str | None = None, timeout: float = 5.0, source: str = "sentinel"):
        self.routing_key, self.url, self.timeout, self.source = routing_key, url or self.URL, timeout, source
        self.min_rank = self.RANK.get(min_severity.upper(), 2)
        self.sent, self.errors, self.skipped = 0, 0, 0

    def __call__(self, alert: dict) -> bool:
        sev = str(alert.get("severity", "")).upper()
        if self.RANK.get(sev, 0) < self.min_rank:
            self.skipped += 1
            return False
        body = json.dumps({
            "routing_key": self.routing_key, "event_action": "trigger", "dedup_key": alert.get("signature") or alert["alert_id"],
            "payload": {"summary": f"[{sev}] {alert['title']}"[:1024], "source": self.source, "severity": self.PD_SEVERITY.get(sev, "error"),
                        "component": alert.get("kind"), "custom_details": {"alert_id": alert["alert_id"], "detail": alert.get("detail")}},
        }, default=str).encode()
        try:
            req = urllib.request.Request(self.url, data=body, headers={"Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(req, timeout=self.timeout):
                self.sent += 1
                return True
        except Exception:
            self.errors += 1
            return False


def notifier_from_env():
    """PagerDuty notifier if PAGERDUTY_ROUTING_KEY is set (PAGERDUTY_MIN_SEVERITY, default HIGH), else None."""
    import os
    key = os.getenv("PAGERDUTY_ROUTING_KEY")
    return PagerDutyNotifier(key, os.getenv("PAGERDUTY_MIN_SEVERITY", "HIGH")) if key else None


def derive_alerts(snap) -> list[dict]:
    """Every distinct problem in this snapshot, each with a stable signature."""
    out = []
    for i in snap.report["rec"]["incidents"]:
        out.append(dict(signature=f"INC|{i['source']}|{i['cause_code']}|{i['stage']}", kind="INCIDENT", severity="MEDIUM" if i["cause_code"] == "DUPLICATE_DELIVERY" else i["severity"],
                        title=(f"{i['cause']}: {i['events']} duplicate rows ({i['loss_pct']}%) in {i['source']}" if i["cause_code"] == "DUPLICATE_DELIVERY"
                               else f"{i['cause']}: {i['events']} events lost ({i['loss_pct']}%) from {i['source']}"),
                        detail=dict(incident=i["incident_id"], stage=i["stage"], action=i["action"], consequence=i["consequence"], evidence=i["evidence"])))
    for src, t in snap.trust.items():
        if src != "overall" and t["score"] < snap.params.trust_gate:
            out.append(dict(signature=f"TRUST|{src}", kind="TRUST", severity="HIGH",
                            title=f"Trust score {t['score']} for {src} is below the activation gate ({snap.params.trust_gate})", detail=dict(components=t["components"], issues=t["open_issues"])))
    d = snap.report["drift"]
    for r in (d[d.severity == "error"] if len(d) else d).itertuples():
        out.append(dict(signature=f"DRIFT|{r.event_type}|{r.field}|{r.kind}", kind="DRIFT", severity="MEDIUM",
                        title=f"{r.kind} on {r.event_type}.{r.field}: {r.events} events quarantined", detail=dict(source=r.source, app_version=r.app_version)))
    for src, n in snap.pii["leak_events"].items():
        out.append(dict(signature=f"PII|{src}", kind="PII", severity="HIGH", title=f"Personal data found in free text from {src}: {n} events",
                        detail=dict(fields=sorted(set(snap.pii["findings"][snap.pii["findings"].category == "free_text_leak"].field)))))
    k = snap.report["kpi"]
    if k["status"] == "NOT_SAFE_TO_DECIDE":
        out.append(dict(signature="KPI|offer_conversion", kind="KPI", severity="HIGH",
                        title=f"Offer conversion is not safe to decide on: reported {k['reported']:.1%}, could be up to {k['upper']:.1%}", detail=dict(message=k["message"])))
    return out


def run_monitor(wh, snap, notifier=None, actor: str = "monitor-agent") -> dict:
    """One monitoring pass: record the trust scores, raise alerts for new problems, resolve the ones that cleared."""
    alerts = derive_alerts(snap)
    new, resolved = [], []
    with wh.tx() as c:
        now = now_ts()
        for src, t in snap.trust.items():
            c.execute("INSERT INTO trust_history (ts, source, score, status, components) VALUES (?,?,?,?,?)",
                      (now, src, t["score"], t["status"], json.dumps(t.get("components", {}))))
        open_rows = c.execute("SELECT alert_id, signature FROM alerts WHERE status IN ('open', 'acknowledged')").fetchall()
        known = {sig: aid for aid, sig in open_rows}
        current = {a["signature"] for a in alerts}
        for a in alerts:
            if a["signature"] in known:
                continue
            aid = "ALR-" + uuid.uuid4().hex[:8]
            row = dict(alert_id=aid, ts=now, **a)
            c.execute("INSERT INTO alerts (alert_id, ts, severity, kind, title, detail, signature, status) VALUES (?,?,?,?,?,?,?,'open')",
                      (aid, now, a["severity"], a["kind"], a["title"], json.dumps(a["detail"], default=str), a["signature"]))
            new.append(row)
        for sig, aid in known.items():
            if sig not in current:
                c.execute("UPDATE alerts SET status = 'resolved' WHERE alert_id = ?", (aid,))
                resolved.append(aid)
        write_audit(c, "MONITOR_RUN", actor, None, dict(new=len(new), resolved=len(resolved), open=len(current)))
    notified = sum(bool(notifier(a)) for a in new) if notifier else 0
    return dict(new=new, resolved=resolved, open=len(current), notified=notified, trust={k: v["score"] for k, v in snap.trust.items()})


def list_alerts(wh, status: str | None = None) -> list[dict]:
    try:
        rows = wh.table_rows("alerts", "ORDER BY ts DESC")
    except Exception:
        return []
    for r in rows:
        try:
            r["detail"] = json.loads(r["detail"]) if r.get("detail") else {}
        except Exception:
            pass
    return [r for r in rows if status is None or r["status"] == status]


def ack_alert(wh, alert_id: str, actor: str) -> bool:
    with wh.tx() as c:
        cur = c.execute("UPDATE alerts SET status = 'acknowledged', acked_by = ?, acked_at = ? WHERE alert_id = ? AND status = 'open'", (actor, now_ts(), alert_id))
        ok = (getattr(cur, "rowcount", 1) or 0) > 0
        if ok:
            write_audit(c, "ALERT_ACKNOWLEDGED", actor, None, dict(alert_id=alert_id))
    return ok


def trust_history(wh) -> list[dict]:
    try:
        return wh.table_rows("trust_history", "ORDER BY ts")
    except Exception:
        return []
