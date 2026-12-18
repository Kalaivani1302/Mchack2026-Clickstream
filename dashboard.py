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
    # NaN is not valid JSON (browsers reject it): turn NaN/NaT into null first.
    return json.loads(json.dumps(_safe(df.astype(object).where(df.notna(), None).to_dict("records")), allow_nan=False, default=str))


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


# ── 1b. Operations summary (one call for the renamed Dashboard page) ─────────

@app.get("/api/ops")
def api_ops():
    """Everything the operations team reviews on one screen: trust, pipeline stage
    totals, gateway health, data-quality counts, approvals and alerts."""
    try:
        snap = _snap()
        rep = snap.report
        s = rep["rec"]["summary"]
        t = snap.trust
        ov = t.get("overall", {})
        kp = rep["kpi"]
        rel = rep["release"]
        q = snap.ls.quarantine
        drift = snap.report["drift"]
        alerts_open = monitor.list_alerts(_wh(), "open")
        pending = actions.list_actions(_wh(), "PROPOSED")

        gw_stats = gateway_get(GW_URL, "/v1/stats", timeout=2.0) or {}
        sm = snap.summary or {}

        stage_totals = {k: int(sm.get(k, 0)) for k in ("manifest", "attempts", "kafka_log", "raw_events", "dead_letter")}
        quar_by_reason = q.groupby("reason_code").size().to_dict() if (len(q) and "reason_code" in q.columns) else {}

        return _ok({
            "trust": {
                "overall_score": ov.get("score", 0),
                "overall_status": ov.get("status", "RED"),
                "by_source": {k: {"score": v["score"], "status": v["status"], "components": v["components"],
                                    "open_issues": v["open_issues"][:3]} for k, v in t.items() if k != "overall"},
            },
            "flow": {"expected": int(s["expected"]), "landed": int(s["landed"]), "missing": int(s["missing"]),
                     "delayed": int(s["delayed"]), "pending": int(s["pending"]), "duplicated": int(s["duplicated"])},
            "stage_totals": stage_totals,
            "quality": {"quarantined": int(len(q)), "quarantine_by_reason": quar_by_reason,
                         "drift_findings": int(len(drift)), "bronze_valid": int(len(snap.ls.bronze)),
                         "bronze_pct": round(100 * len(snap.ls.bronze) / max(len(snap.ls.raw), 1), 1)},
            "kpi": {"reported": round(kp["reported"] * 100, 1) if kp.get("reported") is not None else None,
                     "upper": round(kp["upper"] * 100, 1) if kp.get("upper") is not None else None,
                     "target": round(kp["target"] * 100, 1), "status": kp["status"], "message": kp.get("message", "")},
            "release": {"status": rel.get("status", ""), "members": rel.get("members", 0), "eligible": rel.get("eligible", 0)},
            "gateway": {"connected": bool(gw_stats), "url": GW_URL,
                         "status_counts": (gw_stats.get("status_counts") or {}) if gw_stats else {},
                         "rows": int(gw_stats.get("rows", 0)) if gw_stats else 0},
            "work": {"alerts_open": len(alerts_open), "pending_approvals": len(pending),
                      "pending": [{"action_id": a["action_id"], "title": a["title"], "kind": a["kind"], "ts": a["ts"]} for a in pending[:5]],
                      "top_alerts": [{"title": a["title"], "severity": a["severity"], "kind": a["kind"]} for a in
                                      sorted(monitor.derive_alerts(snap), key=lambda x: {"HIGH": 0, "MEDIUM": 1, "LOW": 2}.get(x["severity"], 3))[:6]]},
            "warehouse": _safe(sm),
            "trust_history": [{"ts": str(r["ts"]), "source": r["source"], "score": r["score"]}
                               for r in monitor.trust_history(_wh())[-120:]],
        })
    except Exception as e:
        return _err(e)


# ── 2. Collect & Verify ───────────────────────────────────────────────────────

SOURCE_ORDER = ["mobile_app", "pos", "campaign_platform", "loyalty_platform"]
SOURCE_LABELS = {"mobile_app": "Mobile app", "pos": "POS", "campaign_platform": "Campaign", "loyalty_platform": "Loyalty"}


def _source_card(g, quarantined: int = 0) -> dict:
    """Reconciliation scorecard for one source's events (a slice of rec['events'])."""
    import pandas as pd
    n = len(g)
    card = {"expected": n, "landed": 0, "missing": 0, "delayed": 0, "pending": 0, "duplicated": 0,
            "landing_rate": None, "lost_at_gateway": 0, "lost_at_kafka": 0, "lost_at_sink": 0,
            "causes": {}, "by_type": [], "latency_avg_s": None, "latency_p95_s": None,
            "last_event": "", "last_landed": "", "quarantined": int(quarantined), "value_at_risk": None, "status": "NO_DATA"}
    if not n:
        return card
    st = g["state"]
    card.update(missing=int((st == "missing").sum()), delayed=int((st == "delayed").sum()), pending=int((st == "pending").sum()),
                duplicated=int((g["wh_rows"] > 1).sum()) if "wh_rows" in g.columns else 0)
    card["landed"] = n - card["missing"]
    card["landing_rate"] = round(100 * card["landed"] / n, 1)
    sl = g["stage_lost"].fillna("none")
    card["lost_at_gateway"] = int((sl == "gateway").sum())
    card["lost_at_kafka"] = int(sl.isin(["kafka", "broker"]).sum())
    card["lost_at_sink"] = int(sl.isin(["sink", "warehouse", "loader"]).sum())
    un = card["missing"] - card["lost_at_gateway"] - card["lost_at_kafka"] - card["lost_at_sink"]
    if un > 0:
        card["lost_at_gateway"] += un
    miss = g[st == "missing"]
    if len(miss) and "cause" in miss.columns:
        card["causes"] = {str(k): int(v) for k, v in miss["cause"].fillna("UNKNOWN").value_counts().items()}
    by = g.groupby("event_type").agg(expected=("event_id", "count"), missing=("state", lambda s: int((s == "missing").sum())),
                                      delayed=("state", lambda s: int((s == "delayed").sum()))).reset_index()
    by["landed"] = by["expected"] - by["missing"]
    by["landing_rate"] = (100 * by["landed"] / by["expected"]).round(1)
    card["by_type"] = by.sort_values("missing", ascending=False).to_dict("records")
    lat = pd.to_numeric(g.loc[st.isin(["landed", "delayed"]), "lateness_s"], errors="coerce").dropna() if "lateness_s" in g.columns else []
    if len(lat):
        lat = lat.clip(lower=0)
        card["latency_avg_s"] = round(float(lat.mean()), 1)
        card["latency_p95_s"] = round(float(lat.quantile(0.95)), 1)
    ts = pd.to_datetime(g["ts"], errors="coerce").dropna()
    if len(ts):
        card["last_event"] = str(ts.max())[:19]
    if "landed_at" in g.columns:
        la = pd.to_datetime(g["landed_at"], errors="coerce").dropna()
        if len(la):
            card["last_landed"] = str(la.max())[:19]
    if "amount" in miss.columns and len(miss):
        amt = pd.to_numeric(miss.loc[miss["event_type"] == "order_completed", "amount"], errors="coerce").dropna()
        if len(amt):
            card["value_at_risk"] = round(float(amt.sum()), 2)
    rate = card["landing_rate"]
    card["status"] = "HEALTHY" if card["missing"] == 0 else ("WATCH" if rate >= 95 else "CRITICAL")
    return card


@app.get("/api/collect")
def api_collect():
    """Reconciliation ledger, incidents, missing events.

    Window rules:
      - ?date_from=&date_to=  : explicit custom range, honoured exactly.
      - ?window=all           : the full period, no default window.
      - no params             : DEFAULT VIEW = the last 7 days ending at the newest event.
    Stage-loss and funnel figures are recomputed from the events inside the active
    window, so the diagram always matches the filter the user sees.
    """
    try:
        import pandas as pd

        snap = _snap()
        rec = snap.report["rec"]
        s_all = rec["summary"]
        led = rec["ledger"]
        ev = rec["events"]

        # ── resolve the active window ──────────────────────────────────────────
        date_from = request.args.get("date_from", "").strip()
        date_to   = request.args.get("date_to", "").strip()
        window_all = request.args.get("window", "").strip().lower() == "all"

        ts_parsed = pd.to_datetime(ev["ts"], errors="coerce") if ("ts" in ev.columns and len(ev)) else pd.Series(dtype="datetime64[ns]")
        data_min = str(ts_parsed.min())[:10] if len(ts_parsed.dropna()) else ""
        data_max = str(ts_parsed.max())[:10] if len(ts_parsed.dropna()) else ""

        default_applied = False
        if not window_all and not date_from and not date_to and data_max:
            date_to = data_max
            try:
                date_from = str(ts_parsed.max() - pd.Timedelta(days=6))[:10]
            except Exception:
                date_from = data_min or date_to
            if data_min and date_from < data_min:
                date_from = data_min
            default_applied = True

        ev_filtered = ev
        if (date_from or date_to) and len(ts_parsed):
            mask = pd.Series(True, index=ev.index)
            if date_from:
                mask &= ts_parsed >= pd.Timestamp(date_from)
            if date_to:
                mask &= ts_parsed < pd.Timestamp(date_to) + pd.Timedelta(days=1)
            ev_filtered = ev[mask.fillna(False)]

        # ── per-source scorecards (always the four platforms, even with no data) ──
        q_df = snap.ls.quarantine
        q_by_src = q_df.groupby("source").size().to_dict() if (len(q_df) and "source" in q_df.columns) else {}
        present = list(ev_filtered["source"].dropna().unique()) if len(ev_filtered) else []
        src_keys = SOURCE_ORDER + sorted(s for s in present if s not in SOURCE_ORDER)
        source_cards = []
        for sk in src_keys:
            gsrc = ev_filtered[ev_filtered["source"] == sk] if len(ev_filtered) else ev_filtered
            c = _source_card(gsrc, q_by_src.get(sk, 0))
            c.pop("by_type"), c.pop("causes")
            c.update(source=sk, label=SOURCE_LABELS.get(sk, sk.replace("_", " ").title()))
            source_cards.append(c)

        # ── optional single-source view: every figure below is then scoped to it ──
        sel_source = request.args.get("source", "").strip()
        if sel_source and sel_source != "all":
            ev_filtered = ev_filtered[ev_filtered["source"] == sel_source] if len(ev_filtered) else ev_filtered
            source_detail = _source_card(ev_filtered, q_by_src.get(sel_source, 0))
        else:
            sel_source = ""
            source_detail = _source_card(ev_filtered, int(sum(q_by_src.values())))
        source_detail["source"] = sel_source or "all"

        # ── stage loss + funnel per source, from the ACTIVE window ─────────────
        stage_loss, funnel_rows = [], []
        if len(ev_filtered):
            stage_val = ev_filtered["stage_lost"].fillna("none") if "stage_lost" in ev_filtered.columns else pd.Series(["none"] * len(ev_filtered), index=ev_filtered.index)
            dup_states = {"delayed": "delayed", "pending": "pending"}
            for src, g in ev_filtered.groupby("source"):
                exp = len(g)
                miss = int((g["state"] == "missing").sum()) if "state" in g.columns else 0
                delayed = int(g["state"].map(lambda x: dup_states.get(x) == "delayed" and x == "delayed").sum()) if "state" in g.columns else 0
                pending = int((g["state"] == "pending").sum()) if "state" in g.columns else 0
                lost_gw = int((stage_val[g.index] == "gateway").sum())
                lost_kafka = int((stage_val[g.index].isin(["kafka", "broker"])).sum())
                lost_sink = int((stage_val[g.index].isin(["sink", "warehouse", "loader"])).sum())
                # Any missing event whose stage is not one of the three hops is lost before the gateway saw it.
                unattributed = miss - (lost_gw + lost_kafka + lost_sink)
                if unattributed > 0:
                    lost_gw += unattributed          # never landed anywhere past the client
                landed = exp - miss
                funnel_rows.append(dict(source=src, expected=exp, gateway=exp - lost_gw, kafka=exp - lost_gw - lost_kafka, landed=landed))
                stage_loss.append(dict(source=src, expected=exp, gateway=exp - lost_gw, kafka=exp - lost_gw - lost_kafka, landed=landed,
                                        lost_at_gateway=lost_gw, lost_at_kafka=lost_kafka, lost_at_sink=lost_sink,
                                        total_lost=miss, loss_pct=round(100 * miss / max(exp, 1), 1),
                                        delayed=delayed, pending=pending))
        by_src = pd.DataFrame(funnel_rows)

        # ── window-scoped summary ──────────────────────────────────────────────
        if len(ev_filtered):
            n_all = len(ev_filtered)
            n_missing = int((ev_filtered["state"] == "missing").sum()) if "state" in ev_filtered.columns else 0
            n_delayed = int((ev_filtered["state"] == "delayed").sum()) if "state" in ev_filtered.columns else 0
            n_pending = int((ev_filtered["state"] == "pending").sum()) if "state" in ev_filtered.columns else 0
            landed_total = n_all - n_missing
            summary = dict(expected=n_all, landed=landed_total, missing=n_missing,
                           delayed=n_delayed, pending=n_pending,
                           duplicated=s_all.get("duplicated", 0), duplicated_scope="all_time" if (date_from or date_to or default_applied) else "window")
        else:
            summary = {k: int(s_all[k]) for k in ("expected", "landed", "missing", "delayed", "pending", "duplicated")} if not sel_source else dict(expected=0, landed=0, missing=0, delayed=0, pending=0, duplicated=0)
            summary["duplicated_scope"] = "window"

        # ── incidents inside the active window ─────────────────────────────────
        incidents = rec["incidents"]
        if (date_from or date_to) and incidents:
            def _hit(i):
                try:
                    ws = pd.to_datetime(str(i.get("window_start", "")), errors="coerce")
                    we = pd.to_datetime(str(i.get("window_end", "")), errors="coerce")
                    lo = pd.Timestamp(date_from) if date_from else None
                    hi = pd.Timestamp(date_to) + pd.Timedelta(days=1) if date_to else None
                    if ws is pd.NaT and we is pd.NaT:
                        return True
                    if lo is not None and we is not pd.NaT and we < lo:
                        return False
                    if hi is not None and ws is not pd.NaT and ws >= hi:
                        return False
                    return True
                except Exception:
                    return True
            incidents = [i for i in incidents if _hit(i)]
        if sel_source:
            incidents = [i for i in incidents if i.get("source") in (sel_source, "all")]

        # ── missing-event breakdowns from the ACTIVE window ────────────────────
        miss_all = ev_filtered[ev_filtered["state"] == "missing"] if ("state" in ev_filtered.columns and len(ev_filtered)) else ev_filtered.iloc[0:0]
        miss_by_type = miss_all.groupby("event_type").size().to_dict() if ("event_type" in miss_all.columns and len(miss_all)) else {}
        miss_by_source = miss_all.groupby("source").size().to_dict() if ("source" in miss_all.columns and len(miss_all)) else {}

        miss_timeline = []
        if "ts" in miss_all.columns and len(miss_all):
            try:
                ts_series = pd.to_datetime(miss_all["ts"], errors="coerce").dropna()
                hourly = ts_series.dt.floor("h").value_counts().sort_index()
                miss_timeline = [{"hour": str(h)[:16], "count": int(c)} for h, c in hourly.items()]
            except Exception:
                pass

        miss_cols = [c for c in ["event_id", "source", "event_type", "ts", "stage_lost", "cause", "channel", "amount", "currency"] if c in miss_all.columns]

        return _ok({
            "summary": summary,
            "sources": source_cards,
            "source_filter": sel_source,
            "source_detail": _safe(source_detail),
            "funnel_by_source": _df_records(by_src),
            "stage_loss": stage_loss,
            "incidents": incidents,
            "missing_events": _df_records(miss_all[miss_cols].head(500)) if len(miss_all) else [],
            "total_missing": int(len(miss_all)),
            "miss_by_type": miss_by_type,
            "miss_by_source": miss_by_source,
            "miss_timeline": miss_timeline,
            "date_range": {"min": data_min, "max": data_max},
            "filter": {"date_from": date_from, "date_to": date_to, "window_all": window_all, "default_applied": default_applied},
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
        r = monitor.run_monitor(_wh(), snap, monitor.notifier_from_env(), actor=actor)
        return _ok({
            "notified": r["notified"],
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

@app.after_request
def _no_store_html(resp):
    """Always serve fresh markup/JSON: the dashboard evolves during a demo and browsers must not cache an old page."""
    resp.headers.setdefault("Cache-Control", "no-store, max-age=0")
    return resp

@app.get("/")
@app.get("/<path:path>")
def ui(path="index.html"):
    return send_from_directory(app.static_folder, "index.html")


if __name__ == "__main__":
    print(f"Sentinel Dashboard -> http://localhost:5050")
    print(f"Warehouse : {DB_URL}")
    print(f"Gateway   : {GW_URL}")
    app.run(port=5050, debug=False, threaded=True)
