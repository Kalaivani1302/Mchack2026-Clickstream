"""Approved schema repairs are stored in the warehouse and replayed on every load, so a repair survives restarts and is visible to everyone."""
from __future__ import annotations

import json

import pandas as pd

from .sqlutil import now_ts


def restore_fix(store, fix: dict):
    """The mutation half of schema.apply_fix: re-apply an approved repair to a freshly loaded store (no quarantine bookkeeping)."""
    et, field, action = fix["event_type"], fix.get("field"), fix["action"]
    note = f"(restored {fix.get('fix_id', '')})"
    if action == "rename_field":
        store.coerce_rules[(et, fix["rename_from"])] = f"rename:{field}"
        store.registry.register(et, lambda s: None, f"map renamed '{fix['rename_from']}' -> '{field}' {note}")
    elif action == "coerce":
        store.coerce_rules[(et, field)] = "number"
        store.registry.register(et, lambda s: None, f"coerce '{field}' string->number {note}")
    elif action == "extend_enum":
        def m(s):
            s["properties"][field]["enum"] = sorted(set(s["properties"][field]["enum"]) | set(fix["values"]))
        store.registry.register(et, m, f"extend enum '{field}' +{fix['values']} {note}")
    elif action == "register_field":
        def m(s):
            s["properties"][field] = {"type": "string"}
        store.registry.register(et, m, f"register optional '{field}' {note}")
    store.invalidate()


def save_fix(conn, fix: dict, actor: str):
    """Persist an approved fix (idempotent on fix_id). Call inside a write transaction."""
    doc = {k: v for k, v in fix.items() if k not in ("downstream_impact",)}
    conn.execute("INSERT OR IGNORE INTO schema_fixes (fix_id, ts, event_type, field, action, params, approved_by) VALUES (?,?,?,?,?,?,?)",
                 (fix["fix_id"], now_ts(), fix["event_type"], fix.get("field"), fix["action"], json.dumps(doc, default=str), actor))


def load_fixes(conn) -> list[dict]:
    try:
        rows = conn.execute("SELECT params FROM schema_fixes ORDER BY ts, fix_id").fetchall()
    except Exception:
        return []
    return [json.loads(r[0]) for r in rows]
