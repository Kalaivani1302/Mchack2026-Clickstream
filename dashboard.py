"""Sentinel Dashboard — Flask backend.
    pip install flask
    python dashboard.py

Exposes every capability from the Streamlit control tower as a JSON API so
the single-file dashboard_ui/index.html can render it without any build step.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
import uuid
import urllib.error
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from flask import Flask, jsonify, request, send_from_directory

from sentinel.envfile import load_env_file
load_env_file()

from sentinel import actions, monitor, traffic
from sentinel.audit import read_audit
from sentinel.live import gateway_get
from sentinel.service import Params, SentinelService
from sentinel.tools import jsonable
from sentinel.warehouse import DEFAULT_URL, Warehouse

app = Flask(__name__, static_folder=str(ROOT / "dashboard_ui"))

DB_URL = os.getenv("SENTINEL_DB_URL") or os.getenv("SENTINEL_DB") or DEFAULT_URL
GW_URL = os.getenv("SENTINEL_GATEWAY_URL", "http://127.0.0.1:8080")
GW_TOK = os.getenv("SENTINEL_ADMIN_TOKEN") or os.getenv("ADMIN_TOKEN")

# ── async job store (in-memory, survives until process restart) ───────────────
# Maps job_id -> {"status": "running"|"done"|"error", "result": {}, "error": ""}
_JOBS: dict[str, dict] = {}
_JOBS_LOCK = threading.Lock()

def _job_start(fn, *args, **kwargs) -> str:
    """Run fn(*args, **kwargs) in a background thread. Returns job_id immediately."""
    jid = str(uuid.uuid4())[:8]
    with _JOBS_LOCK:
        _JOBS[jid] = {"status": "running", "result": None, "error": None, "started": time.time()}
    def _run():
        try:
            result = fn(*args, **kwargs)
            with _JOBS_LOCK:
                _JOBS[jid]["status"] = "done"
                _JOBS[jid]["result"] = result
        except Exception as exc:
            with _JOBS_LOCK:
                _JOBS[jid]["status"] = "error"
                _JOBS[jid]["error"] = str(exc)
    threading.Thread(target=_run, daemon=True).start()
    return jid

@app.get("/api/job/<jid>")
def api_job_status(jid):
    with _JOBS_LOCK:
        job = _JOBS.get(jid)
    if not job:
        return jsonify({"ok": False, "error": "unknown job"}), 404
    return jsonify({"ok": True, "job_id": jid, **job})


# ── helpers ───────────────────────────────────────────────────────────────────

def _wh():
    return Warehouse(DB_URL)


def _svc(params: Params | None = None):
    wh = _wh()
    gw_ok = gateway_get(GW_URL, "/healthz", timeout=1.0) is not None
    gateway = dict(url=GW_URL, token=GW_TOK) if gw_ok else None
    return SentinelService(wh, params or Params(), gateway, "dashboard")


def _snap(params: Params | None = None):
    return _svc(params).load()


def _safe(obj):
    """Make any object JSON-serialisable (handles DataFrames, numpy types, etc.)."""
    return jsonable(obj)


def _df_records(df):
    if df is None or (hasattr(df, "__len__") and len(df) == 0):
        return []
    return json.loads(json.dumps(_safe(df.to_dict("records"))))


def _ok(data):
    return jsonify({"ok": True, **data})


def _err(msg, code=500):
    return jsonify({"ok": False, "error": str(msg)}), code


# ── 1. Command centre ─────────────────────────────────────────────────────────

@app.get("/api/command")
def api_command():
    """Full command-centre snapshot: trust, KPIs, alerts, pending actions."""
    try:
        snap = _snap()
        rep = snap.report
        s = rep["rec"]["summary"]
        t = snap.trust
        ov = t.get("overall", {})
        kp = rep["kpi"]
        rel = rep["release"]
        alerts = monitor.list_alerts(_wh(), "open")
        pending = actions.list_actions(_wh(), "PROPOSED")

        # Trust by source
        sources = {}
        for k, v in t.items():
            if k == "overall":
                continue
            sources[k] = {
                "score": v["score"],
                "status": v["status"],
                "components": v["components"],
                "open_issues": v["open_issues"][:3],
                "metrics": v.get("metrics", {}),
            }

        return _ok({
            "trust": {
                "overall_score": ov.get("score", 0),
                "overall_status": ov.get("status", "RED"),
                "by_source": sources,
            },
            "summary": {
                "expected": s["expected"],
                "landed": s["landed"],
                "missing": s["missing"],
                "duplicated": s["duplicated"],
                "delayed": s["delayed"],
                "pending": s["pending"],
            },
            "kpi": {
                "reported": round(kp["reported"] * 100, 1) if kp.get("reported") is not None else None,
                "upper": round(kp["upper"] * 100, 1) if kp.get("upper") is not None else None,
                "target": round(kp["target"] * 100, 1),
                "status": kp["status"],
                "message": kp.get("message", ""),
            },
            "release": {
                "status": rel.get("status", ""),
                "members": rel.get("members", 0),
                "eligible": rel.get("eligible", 0),
            },
            "alerts_open": len(alerts),
            "pending_approvals": len(pending),
            "top_alerts": [
                {"title": a["title"], "severity": a["severity"], "kind": a["kind"]}
                for a in sorted(
                    monitor.derive_alerts(snap),
                    key=lambda x: {"HIGH": 0, "MEDIUM": 1, "LOW": 2}.get(x["severity"], 3),
                )[:6]
            ],
            "trust_history": [
                {"ts": str(r["ts"]), "source": r["source"], "score": r["score"]}
                for r in monitor.trust_history(_wh())[-120:]
            ],
        })
    except Exception as e:
        return _err(e)


# ── 2. Collect & Verify ───────────────────────────────────────────────────────

@app.get("/api/collect")
def api_collect():
    """Reconciliation ledger, incidents, missing events. Accepts ?date_from=YYYY-MM-DD&date_to=YYYY-MM-DD"""
    try:
        snap = _snap()
        rec = snap.report["rec"]
        s = rec["summary"]
        led = rec["ledger"]
        ev = rec["events"]

        # ── date filter ───────────────────────────────────────────────────────
        date_from = request.args.get("date_from", "")
        date_to   = request.args.get("date_to", "")

        import pandas as pd
        ev_filtered = ev.copy()
        if date_from:
            ev_filtered = ev_filtered[ev_filtered["ts"] >= date_from]
        if date_to:
            ev_filtered = ev_filtered[ev_filtered["ts"] <= date_to + " 23:59:59"]

        # Funnel by source (expected→gateway→kafka→landed)
        by_src = (
            led.groupby("source")[["expected", "gateway", "kafka", "landed"]]
            .sum()
            .reset_index()
        )

        # Stage-level loss per source (how many dropped at each hop)
        stage_loss = []
        for _, row in by_src.iterrows():
            exp = int(row["expected"])
            gw  = int(row["gateway"])
            kaf = int(row["kafka"])
            lan = int(row["landed"])
            stage_loss.append({
                "source":        row["source"],
                "expected":      exp,
                "gateway":       gw,
                "kafka":         kaf,
                "landed":        lan,
                "lost_at_gateway":  max(exp - gw, 0),
                "lost_at_kafka":    max(gw - kaf, 0),
                "lost_at_sink":     max(kaf - lan, 0),
                "total_lost":       max(exp - lan, 0),
                "loss_pct":         round(100 * max(exp - lan, 0) / max(exp, 1), 1),
            })

        # Event-type breakdown of missing events
        miss_all = ev_filtered[ev_filtered["state"] == "missing"]
        miss_by_type = {}
        if "event_type" in miss_all.columns:
            miss_by_type = miss_all.groupby("event_type").size().to_dict()
        miss_by_source = {}
        if "source" in miss_all.columns:
            miss_by_source = miss_all.groupby("source").size().to_dict()

        # Timeline: missing events grouped by hour (for sparkline)
        miss_timeline = []
        if "ts" in miss_all.columns and len(miss_all):
            try:
                ts_series = pd.to_datetime(miss_all["ts"], errors="coerce").dropna()
                hourly = ts_series.dt.floor("h").value_counts().sort_index()
                miss_timeline = [
                    {"hour": str(h)[:16], "count": int(c)}
                    for h, c in hourly.items()
                ]
            except Exception:
                pass

        # Available date range for the picker
        date_range = {"min": "", "max": ""}
        if "ts" in ev.columns and len(ev):
            try:
                ts_all = pd.to_datetime(ev["ts"], errors="coerce").dropna()
                date_range = {
                    "min": str(ts_all.min())[:10],
                    "max": str(ts_all.max())[:10],
                }
            except Exception:
                pass

        miss_cols = [c for c in ["event_id", "source", "event_type", "ts", "stage_lost", "cause", "channel", "amount", "currency"] if c in miss_all.columns]

        return _ok({
            "summary": {k: int(s[k]) for k in ("expected", "landed", "missing", "delayed", "pending", "duplicated")},
            "funnel_by_source": _df_records(by_src),
            "stage_loss": stage_loss,
            "incidents": rec["incidents"],
            "missing_events": _df_records(miss_all[miss_cols].head(500)),
            "total_missing": int((ev_filtered["state"] == "missing").sum()),
            "miss_by_type": miss_by_type,
            "miss_by_source": miss_by_source,
            "miss_timeline": miss_timeline,
            "date_range": date_range,
            "filter": {"date_from": date_from, "date_to": date_to},
        })
    except Exception as e:
        return _err(e)


# ── 3. Validate & Heal ────────────────────────────────────────────────────────

@app.get("/api/heal")
def api_heal():
    """Schema drift findings, quarantine summary."""
    try:
        snap = _snap()
        d = snap.report["drift"]
        q = snap.ls.quarantine
        fixes = _wh().table_rows("schema_fixes")

        drift_cols = [c for c in ["drift_id", "kind", "severity", "source", "event_type", "field", "app_version", "events", "pct_of_type", "first_seen", "last_seen"] if c in d.columns]
        quar_cols = [c for c in ["event_id", "source", "event_type", "ts", "user_id", "reason_code", "field", "detail", "app_version"] if c in q.columns]

        # Quarantine reason breakdown
        reason_counts = {}
        if len(q) and "reason_code" in q.columns:
            reason_counts = q.groupby("reason_code").size().to_dict()

        return _ok({
            "drift": _df_records(d[drift_cols]) if len(d) else [],
            "quarantine_total": len(q),
            "quarantine_sample": _df_records(q[quar_cols].head(300)) if len(q) else [],
            "quarantine_by_reason": reason_counts,
            "bronze_total": len(snap.ls.bronze),
            "repairs_applied": len(fixes),
            "fixes": [
                {k: str(v) for k, v in f.items()}
                for f in fixes
            ],
        })
    except Exception as e:
        return _err(e)


@app.post("/api/heal/propose_fix")
def api_heal_propose():
    """Get the proposed fix details for a drift finding."""
    try:
        from sentinel.schema import propose_fix, repair_preview
        body = request.json or {}
        drift_id = body.get("drift_id")
        if not drift_id:
            return _err("drift_id required", 400)
        snap = _snap()
        fx = propose_fix(snap.ls, drift_id)
        if fx.get("error"):
            return _err(fx["error"], 400)
        result = {k: _safe(v) for k, v in fx.items()}
        if fx.get("recoverable"):
            pv = repair_preview(snap.ls, fx)
            result["preview"] = {
                "would_recover": pv["would_recover"],
                "remaining": pv["remaining"],
                "total": pv["total"],
                "samples": [
                    {"event_id": x["event_id"], "before": str(x["before"]), "after": str(x["after"]), "valid_after": x["valid_after"]}
                    for x in (pv.get("samples") or [])[:5]
                ],
            }
        return _ok({"fix": result})
    except Exception as e:
        return _err(e)


@app.post("/api/heal/apply_fix")
def api_heal_apply():
    """Queue or immediately apply a schema fix."""
    try:
        body = request.json or {}
        drift_id = body.get("drift_id")
        actor = body.get("actor", "dashboard")
        immediate = body.get("immediate", False)
        if not drift_id:
            return _err("drift_id required", 400)
        svc = _svc()
        snap = svc.load()
        from sentinel.schema import propose_fix
        fx = propose_fix(snap.ls, drift_id)
        if fx.get("error"):
            return _err(fx["error"], 400)
        aid = actions.propose(
            svc.wh,
            "schema_fix",
            f"{fx['action']} {fx['event_type']}.{fx['field']}",
            {"drift_id": drift_id},
            fx["description"],
            f"ui:{actor}",
        )
        if immediate:
            res = actions.ActionExecutor(svc).decide(aid, True, actor)
            return _ok({"queued": aid, "applied": res["ok"], "message": res.get("message", "")})
        return _ok({"queued": aid, "message": "Queued for approval in Actions & Audit."})
    except Exception as e:
        return _err(e)


# ── 4. Govern & Protect ───────────────────────────────────────────────────────

@app.get("/api/govern")
def api_govern():
    """PII scan, consent summary, policy matrix."""
    try:
        snap = _snap()
        pii = snap.pii
        cust = snap.customers

        # Policy matrix
        policy_rows = _df_records(snap.policy)

        # Consent breakdown by region
        consent_summary = {}
        if len(cust) and "region" in cust.columns:
            for col in [c for c in cust.columns if c.startswith("consent_")]:
                purpose = col.replace("consent_", "")
                by_region = cust.groupby(["region", col]).size().unstack(fill_value=0)
                consent_summary[purpose] = {
                    region: by_region.loc[region].to_dict()
                    for region in by_region.index
                }

        # PII findings
        findings_df = pii.get("findings")
        findings = _df_records(findings_df) if findings_df is not None and len(findings_df) else []

        return _ok({
            "pii": {
                "findings": findings,
                "leak_events": pii.get("leak_events", {}),
                "total_fields_tagged": len(findings),
            },
            "consent": {
                "summary": consent_summary,
                "total_customers": len(cust),
            },
            "policy_matrix": policy_rows,
        })
    except Exception as e:
        return _err(e)


@app.post("/api/govern/may_i_use")
def api_may_i_use():
    """Answer 'may I use this dataset for this purpose in this region?'"""
    try:
        from sentinel import livegov
        body = request.json or {}
        dataset = body.get("dataset", "gold")
        purpose = body.get("purpose", "marketing_email")
        region = body.get("region", "US")
        snap = _snap()
        result = livegov.may_i_use(snap, dataset, purpose, region)
        return _ok({"result": _safe(result)})
    except Exception as e:
        return _err(e)


@app.post("/api/govern/dsar_locate")
def api_dsar_locate():
    try:
        from sentinel import livegov
        body = request.json or {}
        uid = body.get("user_id", "").strip()
        if not uid:
            return _err("user_id required", 400)
        loc = livegov.dsar_locate(_wh(), uid)
        return _ok({"location": _safe(loc)})
    except Exception as e:
        return _err(e)


@app.post("/api/govern/dsar_erase")
def api_dsar_erase():
    try:
        body = request.json or {}
        uid = body.get("user_id", "").strip()
        reason = body.get("reason", "").strip()
        actor = body.get("actor", "dashboard")
        if not uid or not reason:
            return _err("user_id and reason required", 400)
        from sentinel.audit import subject_hash
        svc = _svc()
        aid = actions.propose(
            svc.wh,
            "dsar_delete",
            f"Erase data subject {subject_hash(uid)}",
            {"user_id": uid, "reason": reason},
            f"erasure request: {reason}",
            f"ui:{actor}",
        )
        res = actions.ActionExecutor(svc).decide(aid, True, actor)
        return _ok({"message": res.get("message", ""), "ok": res["ok"]})
    except Exception as e:
        return _err(e)


# ── 5. Discover & Act ─────────────────────────────────────────────────────────

@app.get("/api/discover")
def api_discover():
    """Sessions, funnel, segments summary."""
    try:
        snap = _snap()
        if snap.empty or snap.events.empty:
            return _ok({"empty": True, "sessions": {}, "funnel_customers": [], "funnel_sessions": [], "distortion": [], "segments": []})

        ss = snap.sessions
        seg_summary = _df_records(snap.segment_summary)
        funnel_c = _df_records(snap.funnel_customers)
        funnel_s = _df_records(snap.funnel_sessions)
        distortion = _df_records(snap.distortion)

        return _ok({
            "empty": False,
            "sessions": ss,
            "funnel_customers": funnel_c,
            "funnel_sessions": funnel_s,
            "distortion": distortion,
            "segments": seg_summary,
        })
    except Exception as e:
        return _err(e)


@app.post("/api/discover/audience_preview")
def api_audience_preview():
    """Preview an audience before releasing it."""
    try:
        from sentinel import livediscover
        body = request.json or {}
        recipe = body.get("recipe", "lapsed_buyers")
        purpose = body.get("purpose", "marketing_email")
        region = body.get("region", "ALL")
        override = body.get("override_reason") or None
        snap = _snap()
        r = livediscover.preview_audience(snap, recipe, purpose, region, override)
        return _ok({"preview": _safe(r)})
    except Exception as e:
        return _err(e)


@app.post("/api/discover/release_audience")
def api_release_audience():
    """Queue or immediately release an audience."""
    try:
        body = request.json or {}
        recipe = body.get("recipe", "lapsed_buyers")
        purpose = body.get("purpose", "marketing_email")
        region = body.get("region", "ALL")
        override = body.get("override_reason") or None
        actor = body.get("actor", "dashboard")
        immediate = body.get("immediate", False)
        svc = _svc()
        snap = svc.load()
        from sentinel import livediscover
        r = livediscover.preview_audience(snap, recipe, purpose, region, override)
        if r["status"] != "READY":
            return _err(f"Audience not ready: {r['message']}", 400)
        params = dict(recipe=recipe, purpose=purpose, region=region)
        if override:
            params["override_reason"] = override
        aid = actions.propose(
            svc.wh,
            "export_audience",
            f"Release {r['audience']}",
            params,
            f"{r['eligible']:,} customers eligible; {r['message']}",
            f"ui:{actor}",
        )
        if immediate:
            res = actions.ActionExecutor(svc).decide(aid, True, actor)
            return _ok({"queued": aid, "applied": res["ok"], "message": res.get("message", "")})
        return _ok({"queued": aid, "message": "Queued for approval."})
    except Exception as e:
        return _err(e)


@app.get("/api/discover/released_audiences")
def api_released_audiences():
    try:
        rows = _wh().table_rows("audience_exports")
        return _ok({"exports": _safe(rows)})
    except Exception as e:
        return _err(e)


# ── 6. Pipeline & Sources ─────────────────────────────────────────────────────

@app.get("/api/pipeline")
def api_pipeline():
    """Gateway stats, source/stage counts, warehouse summary."""
    try:
        snap = _snap()
        sm = snap.summary or {}
        gw_stats = gateway_get(GW_URL, "/v1/stats", timeout=2.0) or {}
        gw_ok = bool(gw_stats)

        # Sources table
        wh_st = snap.ls.st["warehouse"].drop_duplicates("event_id")
        man_st = snap.ls.st["manifest"].drop_duplicates("event_id")
        sources = []
        for src in sorted(set(wh_st.source) | set(man_st.source)):
            sources.append({
                "source": src,
                "expected": int((man_st.source == src).sum()),
                "landed": int((wh_st.source == src).sum()),
                "customers": int(wh_st[wh_st.source == src].user_id.nunique()),
                "last_event": str(wh_st[wh_st.source == src].ts.max())[:19] if (wh_st.source == src).any() else "",
            })

        return _ok({
            "gateway": {
                "connected": gw_ok,
                "url": GW_URL,
                "stats": _safe(gw_stats),
            },
            "warehouse_summary": _safe(sm),
            "sources": sources,
            "stage_counts": {
                "manifest": int(sm.get("manifest", 0)),
                "attempts": int(sm.get("attempts", 0)),
                "kafka_log": int(sm.get("kafka_log", 0)),
                "raw_events": int(sm.get("raw_events", 0)),
                "dead_letter": int(sm.get("dead_letter", 0)),
            },
        })
    except Exception as e:
        return _err(e)


@app.post("/api/pipeline/reset_gateway")
def api_reset_gateway():
    try:
        actor = (request.json or {}).get("actor", "dashboard")
        out = traffic.reset(GW_URL, GW_TOK)
        return _ok({"result": out})
    except Exception as e:
        return _err(e)


@app.post("/api/pipeline/replay_sink")
def api_replay_sink():
    try:
        from sentinel.live import gateway_post
        r = gateway_post(GW_URL, "/admin/replay_sink", {}, token=GW_TOK)
        return _ok({"result": _safe(r)})
    except Exception as e:
        return _err(e)


@app.post("/api/pipeline/raise_quota")
def api_raise_quota():
    try:
        body = request.json or {}
        source = body.get("source", "mobile_app")
        quota = int(body.get("quota", 120))
        actor = body.get("actor", "dashboard")
        svc = _svc()
        aid = actions.propose(
            svc.wh,
            "raise_quota",
            f"Raise {source} quota to {quota}/min",
            {"source": source, "quota": quota},
            f"Manual quota raise from dashboard by {actor}",
            f"ui:{actor}",
        )
        if svc.gateway:
            res = actions.ActionExecutor(svc).decide(aid, True, actor)
            return _ok({"message": res.get("message", ""), "ok": res["ok"]})
        return _ok({"queued": aid, "message": "Queued — connect the gateway to apply it."})
    except Exception as e:
        return _err(e)


# ── 7. Actions & Audit ────────────────────────────────────────────────────────

@app.get("/api/actions")
def api_actions():
    wh = _wh()
    try:
        pending = actions.list_actions(wh, "PROPOSED")
        done = [a for a in actions.list_actions(wh) if a["status"] != "PROPOSED"]
        alerts_all = monitor.list_alerts(wh)
        return _ok({
            "pending": _safe(pending),
            "decided": _safe(done[:50]),
            "alerts": _safe(alerts_all),
        })
    except Exception as e:
        return _err(e)


@app.post("/api/actions/decide")
def api_actions_decide():
    try:
        body = request.json or {}
        action_id = body.get("action_id")
        approve = bool(body.get("approve", True))
        actor = body.get("actor", "dashboard")
        note = body.get("note", "")
        if not action_id:
            return _err("action_id required", 400)
        svc = _svc()
        res = actions.ActionExecutor(svc).decide(action_id, approve, actor, note)
        return _ok({"result": _safe(res)})
    except Exception as e:
        return _err(e)


@app.post("/api/actions/ack_alert")
def api_ack_alert():
    try:
        body = request.json or {}
        alert_id = body.get("alert_id")
        actor = body.get("actor", "dashboard")
        if not alert_id:
            return _err("alert_id required", 400)
        ok = monitor.ack_alert(_wh(), alert_id, actor)
        return _ok({"acknowledged": ok})
    except Exception as e:
        return _err(e)


@app.post("/api/actions/run_monitor")
def api_run_monitor():
    try:
        actor = (request.json or {}).get("actor", "dashboard")
        snap = _snap()
        r = monitor.run_monitor(_wh(), snap, None, actor=actor)
        return _ok({
            "new_alerts": len(r["new"]),
            "resolved": len(r["resolved"]),
            "open": r["open"],
            "trust": r["trust"],
        })
    except Exception as e:
        return _err(e)


@app.get("/api/audit")
def api_audit():
    try:
        rows = read_audit(_wh(), 400)
        return _ok({"trail": _safe(rows)})
    except Exception as e:
        return _err(e)


# ── 8. Original metrics (backward-compat) ────────────────────────────────────

@app.get("/api/metrics")
def metrics():
    try:
        w = _wh()
        with w.session() as c:
            def q(sql):
                return c.execute(sql).fetchone()[0] or 0
            expected    = q("SELECT COUNT(*) FROM manifest")
            landed      = q("SELECT COUNT(DISTINCT event_id) FROM raw_events")
            missing     = q("SELECT COUNT(*) FROM v_missing_events") if expected else 0
            quarantined = q("SELECT COUNT(*) FROM quarantine")
            bronze      = q("SELECT COUNT(*) FROM bronze_events")
            sources     = c.execute("SELECT source, COUNT(*) FROM manifest GROUP BY source").fetchall()
            by_source   = {r[0]: r[1] for r in sources}
            funnel_row  = c.execute("""
                SELECT
                    COUNT(DISTINCT m.event_id)                                        AS expected,
                    COUNT(DISTINCT a.event_id)                                        AS gateway,
                    COUNT(DISTINCT k.event_id)                                        AS kafka,
                    COUNT(DISTINCT r.event_id)                                        AS landed
                FROM manifest m
                LEFT JOIN (SELECT event_id FROM gateway_attempts WHERE status=200) a ON a.event_id=m.event_id
                LEFT JOIN (SELECT DISTINCT event_id FROM kafka_log)               k ON k.event_id=m.event_id
                LEFT JOIN (SELECT DISTINCT event_id FROM raw_events)              r ON r.event_id=m.event_id
            """).fetchone()
            q_reasons   = c.execute("SELECT reason_code, COUNT(*) FROM quarantine GROUP BY reason_code").fetchall()
        trust_score = round(max(0, min(100, 100 - (missing / max(expected, 1)) * 100)), 1) if expected else 0
        trust_status = "GREEN" if trust_score >= 85 else "AMBER" if trust_score >= 70 else "RED"
        return jsonify(dict(
            expected=expected, landed=landed, missing=missing,
            quarantined=quarantined, bronze=bronze,
            trust_score=trust_score, trust_status=trust_status,
            by_source=by_source,
            funnel=dict(expected=funnel_row[0], gateway=funnel_row[1], kafka=funnel_row[2], landed=funnel_row[3]),
            quarantine_reasons={r[0]: r[1] for r in q_reasons},
        ))
    except Exception as e:
        return jsonify(error=str(e)), 500


# ── 9. Produce events (async — returns job_id, never times out) ───────────────

def _run_scenario(scenario: str, body: dict) -> dict:
    """Execute a produce scenario synchronously. Called from a background thread."""
    if scenario == "rate_limit":
        out = traffic.rate_limit_story(GW_URL, GW_TOK)
    elif scenario == "contract_break":
        out = traffic.contract_break(GW_URL)
    elif scenario == "sink_trouble":
        out = traffic.sink_trouble(GW_URL, GW_TOK)
    elif scenario == "clear_faults":
        out = traffic.set_faults(GW_URL, GW_TOK)
    elif scenario == "loyalty_mismatch":
        out = traffic.loyalty_mismatch(GW_URL)
    elif scenario == "campaign_wave":
        out = traffic.campaign_wave(GW_URL, body.get("channel", "email"), int(body.get("customers", 25)))
    elif scenario == "mobile_journey":
        from gateway.sim_client import SimClient
        n        = int(body.get("customers", 5))
        region   = body.get("region", "US")
        offer_id = body.get("offer_id", "OFF-BUNDLE")
        camp_id  = body.get("campaign_id", "CMP-HOLIDAY-26")
        channel  = body.get("channel", "in_app")
        total    = float(body.get("order_total", 25.0))
        store_id = body.get("store_id", "S001")
        items    = int(body.get("items_count", 3))
        app_ver  = body.get("app_version", "5.1.0")
        c = SimClient(GW_URL, "mobile_app")
        events = []
        for i in range(n):
            uid = f"u{i:04d}"
            common = dict(app_version=app_ver, device_id=f"dev-{i}")
            events.append(c.event("offer_viewed",    uid, region, dict(offer_id=offer_id, campaign_id=camp_id, channel=channel, **common)))
            events.append(c.event("offer_activated", uid, region, dict(offer_id=offer_id, campaign_id=camp_id, channel=channel, **common)))
            events.append(c.event("order_completed", uid, region, dict(order_id=f"ORD-{i:04d}", order_total=total, currency="CAD" if region == "CA" else "USD", store_id=store_id, channel="in_app", items_count=items, **common)))
        c.manifest(events)
        st_code, res = c.send(events)
        out = dict(customers=n, events=len(events), accepted=res.get("accepted", 0), status=st_code)
    elif scenario == "pos_order":
        from gateway.sim_client import SimClient
        n        = int(body.get("count", 1))
        region   = body.get("region", "US")
        store_id = body.get("store_id", "S001")
        total    = float(body.get("order_total", 18.50))
        currency = body.get("currency", "USD")
        items    = int(body.get("items_count", 2))
        offer_id = body.get("offer_id") or None
        c = SimClient(GW_URL, "pos")
        events = []
        for i in range(n):
            p = dict(order_id=f"POS-{i:04d}", order_total=total, currency=currency, store_id=store_id, channel="pos", items_count=items, app_version="1.0.0", device_id=f"pos-{store_id}-{i}")
            if offer_id:
                p["offer_id"] = offer_id
            events.append(c.event("order_completed", f"p{i:04d}", region, p))
        c.manifest(events)
        st_code, res = c.send(events)
        out = dict(orders=n, accepted=res.get("accepted", 0), store=store_id, total_per_order=total, currency=currency)
    elif scenario == "loyalty_credit":
        from gateway.sim_client import SimClient
        region   = body.get("region", "US")
        order_id = body.get("order_id", "LO001")
        points   = int(body.get("points", 25))
        ledger   = body.get("ledger_id", "LED-001")
        tier     = body.get("tier", "gold")
        c = SimClient(GW_URL, "loyalty_platform")
        ev = c.event("loyalty_points_credited", "u0001", region, dict(order_id=order_id, points=points, ledger_id=ledger, tier=tier))
        c.manifest([ev])
        st_code, res = c.send([ev])
        out = dict(order_id=order_id, points=points, ledger_id=ledger, accepted=res.get("accepted", 0))
    else:
        raise ValueError(f"Unknown scenario: {scenario}")
    out.pop("outbox", None)
    return out


@app.post("/api/produce")
def produce():
    body     = request.json or {}
    scenario = body.get("scenario")
    if not scenario:
        return jsonify(error="scenario required"), 400

    # Scenarios that call Confluent Cloud Kafka (backfill, produce) run async.
    # Light admin calls (clear_faults) can run inline — they just hit /admin/config.
    INLINE = {"clear_faults", "loyalty_credit"}
    if scenario in INLINE:
        try:
            out = _run_scenario(scenario, body)
            return jsonify(ok=True, async_=False, result=out)
        except traffic.AdminRequired as e:
            return jsonify(ok=False, error=str(e)), 403
        except (TimeoutError, urllib.error.URLError) as e:
            return jsonify(ok=False, error=f"Gateway call timed out: {e}"), 504
        except Exception as e:
            return jsonify(ok=False, error=str(e)), 500

    # Everything else: fire-and-forget into a background thread
    jid = _job_start(_run_scenario, scenario, body)
    return jsonify(ok=True, async_=True, job_id=jid)


# ── Serve UI ──────────────────────────────────────────────────────────────────

@app.get("/")
@app.get("/<path:path>")
def ui(path="index.html"):
    return send_from_directory(app.static_folder, "index.html")


if __name__ == "__main__":
    print(f"Sentinel Dashboard -> http://localhost:5050")
    print(f"Warehouse : {DB_URL}")
    print(f"Gateway   : {GW_URL}")
    app.run(port=5050, debug=False, threaded=True)
