"""The approval queue. Agents PROPOSE; a person APPROVES or REJECTS; only then does anything run. Every decision is audited.

Kinds: raise_quota, reconsume (gateway), schema_fix (a repair that is saved and replayed), export_audience, dsar_delete.
"""
from __future__ import annotations

import json
import uuid

from .audit import subject_hash, write_audit
from .live import gateway_post
from .livediscover import export_audience
from .livefix import save_fix
from .livegov import dsar_delete
from .schema import apply_fix, propose_fix
from .sqlutil import now_ts

KINDS = ("raise_quota", "reconsume", "schema_fix", "export_audience", "dsar_delete")


def propose(wh, kind: str, title: str, params: dict, rationale: str, proposed_by: str) -> str:
    """Queue an action for a human decision. An identical pending proposal is returned rather than duplicated."""
    if kind not in KINDS:
        raise ValueError(f"unknown action kind '{kind}'. Use one of {KINDS}")
    doc = json.dumps(params, sort_keys=True, default=str)
    with wh.tx() as c:
        row = c.execute("SELECT action_id FROM proposed_actions WHERE kind = ? AND params = ? AND status = 'PROPOSED'", (kind, doc)).fetchone()
        if row:
            return row[0]
        aid = "ACT-" + uuid.uuid4().hex[:8]
        c.execute("INSERT INTO proposed_actions (action_id, ts, kind, title, params, rationale, proposed_by, status) VALUES (?,?,?,?,?,?,?, 'PROPOSED')",
                  (aid, now_ts(), kind, title, doc, rationale, proposed_by))
        write_audit(c, "ACTION_PROPOSED", proposed_by, None, dict(action_id=aid, kind=kind, title=title))
    return aid


def list_actions(wh, status: str | None = None) -> list[dict]:
    try:
        rows = wh.table_rows("proposed_actions", "ORDER BY ts DESC")
    except Exception:
        return []
    for r in rows:
        for k in ("params", "result"):
            try:
                r[k] = json.loads(r[k]) if r.get(k) else {}
            except Exception:
                pass
    return [r for r in rows if status is None or r["status"] == status]


class ActionExecutor:
    """Runs an approved action. It re-reads the warehouse first, so it decides on current data, not on what the proposer saw."""

    def __init__(self, svc):
        self.svc, self.wh = svc, svc.wh

    def decide(self, action_id: str, approve: bool, actor: str, note: str = "") -> dict:
        rows = [a for a in list_actions(self.wh) if a["action_id"] == action_id]
        if not rows:
            return dict(ok=False, status="NOT_FOUND", message=f"no action {action_id}")
        a = rows[0]
        if a["status"] != "PROPOSED":
            return dict(ok=False, status=a["status"], message=f"{action_id} was already {a['status'].lower()} by {a['decided_by']}")
        if not approve:
            self._finish(a, "REJECTED", actor, dict(note=note))
            return dict(ok=True, status="REJECTED", message="Rejected. Nothing was changed.")
        try:
            result = getattr(self, "_" + a["kind"])(a["params"], actor)
            self._finish(a, "APPROVED", actor, result)
            return dict(ok=True, status="APPROVED", result=result, message=result.get("message", "Done."))
        except Exception as e:
            self._finish(a, "FAILED", actor, dict(error=f"{type(e).__name__}: {e}"))
            return dict(ok=False, status="FAILED", message=f"{type(e).__name__}: {e}")

    # ---- handlers -----------------------------------------------------------------------------------------------------------------
    def _gw(self):
        g = self.svc.gateway
        if not g or not g.get("url"):
            raise RuntimeError("no gateway is configured, so this action cannot be applied (set the gateway URL and admin token)")
        return g

    def _raise_quota(self, p: dict, actor: str) -> dict:
        g = self._gw()
        r = gateway_post(g["url"], "/admin/config", dict(quota=int(p["quota"]), source=p["source"], reset_window=True), token=g.get("token"))
        if not r or r.get("error"):
            raise RuntimeError(f"gateway refused the change: {r}")
        return dict(message=f"{p['source']} quota is now {p['quota']} per minute. The sending app can replay what was rejected.", gateway=r)

    def _reconsume(self, p: dict, actor: str) -> dict:
        g = self._gw()
        r = gateway_post(g["url"], "/admin/replay_sink", {}, token=g.get("token"))
        if not r or r.get("error"):
            raise RuntimeError(f"gateway refused the request: {r}")
        return dict(message="Re-consume requested: the loader will land the offsets that never arrived.", gateway=r)

    def _schema_fix(self, p: dict, actor: str) -> dict:
        snap = self.svc.load()
        fx = propose_fix(snap.ls, p["drift_id"])
        if fx.get("error"):
            raise RuntimeError("that drift is no longer present: it may already have been repaired")
        if not fx.get("recoverable"):
            raise RuntimeError("this drift cannot be repaired downstream; it needs a fix at the source")
        res = apply_fix(snap.ls, fx)
        with self.wh.tx() as c:
            save_fix(c, fx, actor)
        return dict(message=f"Repair saved and replayed: {res['recovered']} events recovered.", recovered=res["recovered"], fix_id=fx["fix_id"], action=fx["action"])

    def _export_audience(self, p: dict, actor: str) -> dict:
        res = export_audience(self.wh, self.svc.load(), p["recipe"], p["purpose"], p.get("region", "ALL"), actor, p.get("override_reason"))
        if res["status"] != "EXPORTED":
            raise RuntimeError(f"{res['status']}: {res.get('message', '')}")
        return dict(message=f"Released {len(res['export_df']):,} customers ({res['export_id']}).", export_id=res["export_id"], released=len(res["export_df"]))

    def _dsar_delete(self, p: dict, actor: str) -> dict:
        res = dsar_delete(self.wh, p["user_id"], actor, p.get("reason", "data-subject erasure request"))
        return dict(message=f"Erased the data subject from {sum(res['found'].values())} records and suppressed future loading.", erased=sum(res["found"].values()), subject_hash=subject_hash(p["user_id"]))

    # ---- bookkeeping --------------------------------------------------------------------------------------------------------------
    def _finish(self, a: dict, status: str, actor: str, result: dict):
        params, title = a["params"], a["title"]
        if a["kind"] == "dsar_delete":                                            # an erased person must not survive in the queue
            h = subject_hash(a["params"].get("user_id", ""))
            params, title = dict(subject_hash=h), f"Erase data subject {h}"
        with self.wh.tx() as c:
            c.execute("UPDATE proposed_actions SET status = ?, decided_by = ?, decided_at = ?, result = ?, params = ?, title = ? WHERE action_id = ?",
                      (status, actor, now_ts(), json.dumps(result, default=str), json.dumps(params, sort_keys=True, default=str), title, a["action_id"]))
            write_audit(c, f"ACTION_{status}", actor, None, dict(action_id=a["action_id"], kind=a["kind"], title=title, result={k: v for k, v in result.items() if k != "gateway"}))


def proposal_for_incident(i: dict) -> dict | None:
    """The one sensible fix for an incident, as a proposal (the UI and the agents propose exactly the same thing)."""
    if i["cause_code"] == "RATE_LIMIT" and i["evidence"].get("recommended_quota"):
        q = int(i["evidence"]["recommended_quota"])
        return dict(kind="raise_quota", title=f"Raise the {i['source']} quota to {q}/min", params=dict(source=i["source"], quota=q),
                    rationale=f"{i['incident_id']}: {i['events']} events rejected (HTTP 429); peak demand {i['evidence'].get('peak_demand_per_min')}/min against {i['evidence'].get('configured_quota')}/min")
    if i["cause_code"] == "SINK_DROP":
        return dict(kind="reconsume", title="Re-read the offsets that never landed", params={}, rationale=f"{i['incident_id']}: the events are still in Kafka; the sink did not land them")
    return None
