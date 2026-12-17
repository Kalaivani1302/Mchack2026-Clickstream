"""Every human or agent-visible action is written to the warehouse (action_audit). Subjects are stored as hashes, never as names or ids."""
from __future__ import annotations

import hashlib
import json

from .sqlutil import now_ts


def subject_hash(user_id: str) -> str:
    return hashlib.sha256(str(user_id).encode()).hexdigest()[:16]


def write_audit(conn, action: str, actor: str, subject: str | None = None, detail: dict | None = None):
    conn.execute("INSERT INTO action_audit (action_ts, action, actor, subject_hash, detail) VALUES (?,?,?,?,?)",
                 (now_ts(), action, actor, subject_hash(subject) if subject else None, json.dumps(detail or {}, default=str)))


def read_audit(wh, limit: int = 200) -> list[dict]:
    try:
        rows = wh.table_rows("action_audit", "ORDER BY action_ts DESC")
    except Exception:
        return []
    out = []
    for r in rows[:limit]:
        try:
            r["detail"] = json.loads(r["detail"]) if r.get("detail") else {}
        except Exception:
            pass
        out.append(r)
    return out
