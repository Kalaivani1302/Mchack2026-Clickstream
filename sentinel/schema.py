"""Schema registry, validation, drift classification, healing (patch + replay)."""
from __future__ import annotations

import copy
import hashlib
from typing import Any

import pandas as pd

from . import ids as _ids

V1_SCHEMAS: dict[str, dict] = {
    "app_open": {
        "required": ["app_version", "device_id"],
        "properties": {"app_version": {"type": "string"}, "device_id": {"type": "string"}},
    },
    "menu_view": {
        "required": ["store_id", "item_id", "app_version", "device_id"],
        "properties": {k: {"type": "string"} for k in ("store_id", "item_id", "app_version", "device_id")},
    },
    "search": {
        "required": ["query", "app_version", "device_id"],
        "properties": {k: {"type": "string"} for k in ("query", "app_version", "device_id")},
    },
    "add_to_cart": {
        "required": ["store_id", "item_id", "qty", "cart_value", "currency", "app_version", "device_id"],
        "properties": {
            "store_id": {"type": "string"}, "item_id": {"type": "string"},
            "qty": {"type": "integer"}, "cart_value": {"type": "number"},
            "currency": {"type": "string", "enum": ["USD", "CAD"]},
            "app_version": {"type": "string"}, "device_id": {"type": "string"},
        },
    },
    "checkout_start": {
        "required": ["store_id", "cart_value", "currency", "payment_type", "app_version", "device_id"],
        "properties": {
            "store_id": {"type": "string"}, "cart_value": {"type": "number"},
            "currency": {"type": "string", "enum": ["USD", "CAD"]},
            "payment_type": {"type": "string", "enum": ["card", "cash", "wallet"]},
            "delivery_note": {"type": "string"},
            "app_version": {"type": "string"}, "device_id": {"type": "string"},
        },
    },
    "order_complete": {
        "required": ["store_id", "order_id", "order_value", "currency", "app_version", "device_id"],
        "properties": {
            "store_id": {"type": "string"}, "order_id": {"type": "string"},
            "order_value": {"type": "number"},
            "currency": {"type": "string", "enum": ["USD", "CAD"]},
            "loyalty_email": {"type": "string"},
            "app_version": {"type": "string"}, "device_id": {"type": "string"},
        },
    },
}

RECOVERABLE = {"TYPE_CHANGE": "coerce", "ENUM_VIOLATION": "extend_enum", "CHANNEL_MISMATCH": "upstream_fix",
               "MISSING_REQUIRED": "upstream_fix", "MALFORMED": "upstream_fix",
               "NEW_FIELD": "register_field"}


def json_type(v: Any) -> str:
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, int):
        return "integer"
    if isinstance(v, float):
        return "number"
    if isinstance(v, str):
        return "string"
    if isinstance(v, dict):
        return "object"
    return "array"


def _type_ok(expected: str, v: Any) -> bool:
    t = json_type(v)
    return t == expected or (expected == "number" and t == "integer")


class SchemaRegistry:
    """Versioned registry. Every patch creates a new version with a change note."""

    def __init__(self, schemas: dict[str, dict]):
        self._hist: dict[str, list[dict]] = {}
        for et, s in schemas.items():
            s = copy.deepcopy(s)
            s["version"] = 1
            s["note"] = "initial registration"
            self._hist[et] = [s]

    def current(self, event_type: str) -> dict | None:
        h = self._hist.get(event_type)
        return h[-1] if h else None

    def history(self) -> list[dict]:
        return [{"event_type": et, "version": s["version"], "note": s["note"]}
                for et, h in self._hist.items() for s in h]

    def register(self, event_type: str, mutate, note: str) -> int:
        new = copy.deepcopy(self._hist[event_type][-1])
        mutate(new)
        new["version"] += 1
        new["note"] = note
        self._hist[event_type].append(new)
        return new["version"]


def validate_payload(schema: dict, payload: Any) -> list[dict]:
    """Return a list of issues: {kind, field, severity, detail}."""
    if not isinstance(payload, dict):
        return [dict(kind="MALFORMED", field="*", severity="error", detail="payload is not a JSON object")]
    issues = []
    props = schema["properties"]
    for f in schema["required"]:
        if f not in payload or payload[f] is None:
            issues.append(dict(kind="MISSING_REQUIRED", field=f, severity="error",
                               detail=f"required field '{f}' is missing"))
    for f, v in payload.items():
        spec = props.get(f)
        if spec is None:
            issues.append(dict(kind="NEW_FIELD", field=f, severity="warn",
                               detail=f"unregistered attribute '{f}' ({json_type(v)})"))
            continue
        if v is None:
            continue
        if not _type_ok(spec["type"], v):
            issues.append(dict(kind="TYPE_CHANGE", field=f, severity="error",
                               detail=f"'{f}' expected {spec['type']}, got {json_type(v)}"))
        elif "enum" in spec and v not in spec["enum"]:
            issues.append(dict(kind="ENUM_VIOLATION", field=f, severity="error",
                               detail=f"'{f}' value '{v}' not in {spec['enum']}"))
    issues += _channel_issues(schema, payload, {i["field"] for i in issues if i["severity"] == "error"})
    return issues


def _channel_issues(schema: dict, payload: dict, flagged: set) -> list[dict]:
    """Channel rules: attributes that belong to a different channel, missing channel-mandatory attributes, channel-restricted values."""
    rules, ch = schema.get("channel_rules"), payload.get("channel")
    if not rules or not isinstance(ch, str) or ch not in rules:
        return []                                   # an unknown channel is already reported as an enum violation
    r, out = rules[ch], []
    scoped = set()
    for v in rules.values():
        scoped |= set(v.get("allowed", [])) | set(v.get("required", []))
    allowed = set(r.get("allowed", [])) | set(r.get("required", []))
    for f in r.get("required", []):
        if (f not in payload or payload[f] is None) and f not in flagged:
            out.append(dict(kind="MISSING_REQUIRED", field=f, severity="error", detail=f"'{f}' is required for channel '{ch}'"))
    for f in payload:
        if f in scoped and f not in allowed:
            out.append(dict(kind="CHANNEL_MISMATCH", field=f, severity="error", detail=f"'{f}' is not valid for channel '{ch}'"))
    for f, vals in r.get("values", {}).items():
        v = payload.get(f)
        if v is not None and v not in vals and f not in flagged:
            out.append(dict(kind="ENUM_VIOLATION", field=f, severity="error", detail=f"'{f}' value '{v}' is not valid for channel '{ch}' (allowed: {vals})"))
    return out


def _apply_coercion(et: str, payload: dict, rules: dict) -> tuple[dict, bool]:
    changed = False
    out = dict(payload)
    for (r_et, field), to in rules.items():
        if r_et != et or field not in out:
            continue
        if to == "number" and isinstance(out[field], str):
            try:
                out[field] = float(out[field])
                changed = True
            except ValueError:
                pass
        elif isinstance(to, str) and to.startswith("rename:"):
            out[to[7:]] = out.pop(field)
            changed = True
    return out, changed


BRONZE_COLS = ["store_id", "item_id", "qty", "cart_value", "order_value", "currency",
               "payment_type", "app_version", "device_id"]


def run_validation(raw: pd.DataFrame, registry: SchemaRegistry, coerce_rules: dict, bronze_cols=None, envelope_required=(), check_event_id=False):
    """Raw -> Bronze (valid) + Quarantine (errors) + Warnings (new fields).

    Bronze deliberately drops free-text and direct-identifier columns (privacy by design).
    """
    cols = list(bronze_cols) if bronze_cols is not None else BRONZE_COLS
    good, bad, warns = [], [], []
    for r in raw.itertuples(index=False):
        schema = registry.current(r.event_type)
        payload = r.payload
        healed = False
        if isinstance(payload, dict) and coerce_rules:
            payload, healed = _apply_coercion(r.event_type, payload, coerce_rules)
        if schema is None:
            issues = [dict(kind="MALFORMED", field="*", severity="error", detail="unknown event_type")]
        else:
            issues = validate_payload(schema, payload)
        if check_event_id and not _ids.is_valid(r.event_id):
            issues.append(dict(kind="MALFORMED", field="event_id", severity="error", detail="event_id must be a string of exactly 16 digits"))
        for f in envelope_required:                       # envelope fields (e.g. customer id) live outside the payload
            if getattr(r, f, None) is None or (isinstance(getattr(r, f), float) and pd.isna(getattr(r, f))):
                issues.append(dict(kind="MISSING_REQUIRED", field=f, severity="error", detail=f"envelope field '{f}' is missing"))
        errors = [i for i in issues if i["severity"] == "error"]
        base = dict(event_id=r.event_id, source=r.source, event_type=r.event_type, ts=r.ts,
                    user_id=r.user_id, region=r.region)
        av = payload.get("app_version") if isinstance(payload, dict) else None
        for i in issues:
            if i["severity"] == "warn":
                warns.append({**base, "kind": i["kind"], "field": i["field"], "app_version": av,
                              "detail": i["detail"]})
        if errors:
            e = errors[0]
            bad.append({**base, "reason_code": e["kind"], "field": e["field"], "detail": e["detail"],
                        "app_version": av, "fix_mode": RECOVERABLE[e["kind"]], "payload": r.payload,
                        "errors": [(x["kind"], x["field"]) for x in errors]})
        else:
            row = {**base, "healed": healed}
            for c in cols:
                row[c] = payload.get(c)
            good.append(row)
    bronze = pd.DataFrame(good, columns=["event_id", "source", "event_type", "ts", "user_id", "region", "healed"] + cols)
    quarantine = pd.DataFrame(bad, columns=["event_id", "source", "event_type", "ts", "user_id", "region",
                                            "reason_code", "field", "detail", "app_version", "fix_mode", "payload", "errors"])
    warnings = pd.DataFrame(warns, columns=["event_id", "source", "event_type", "ts", "user_id", "region",
                                            "kind", "field", "app_version", "detail"])
    for df in (bronze, quarantine, warnings):
        df["ts"] = pd.to_datetime(df["ts"])          # keep an empty table datetime-typed
    return bronze, quarantine, warnings


def drift_report(store) -> pd.DataFrame:
    """Classify every distinct drift pattern with volume, window and fix mode."""
    q, w, raw = store.quarantine, store.warnings, store.raw
    base = raw.groupby(["source", "event_type"]).size().rename("type_volume")
    rows = []
    if len(q):
        ex = pd.DataFrame([(r.source, r.event_type, k, f, r.app_version, r.ts)
                           for r in q.itertuples(index=False) for k, f in r.errors],
                          columns=["source", "event_type", "kind", "field", "app_version", "ts"])
        g = ex.groupby(["source", "event_type", "kind", "field", "app_version"], dropna=False).agg(
            events=("ts", "count"), first_seen=("ts", "min"), last_seen=("ts", "max")).reset_index()
        for r in g.itertuples(index=False):
            rows.append(dict(kind=r.kind, severity="error", source=r.source, event_type=r.event_type,
                             field=r.field, app_version=r.app_version, events=r.events,
                             first_seen=r.first_seen, last_seen=r.last_seen, fix_mode=RECOVERABLE[r.kind]))
    if len(w):
        g = w.groupby(["source", "event_type", "kind", "field", "app_version"], dropna=False).agg(
            events=("event_id", "count"), first_seen=("ts", "min"), last_seen=("ts", "max")).reset_index()
        for r in g.itertuples(index=False):
            rows.append(dict(kind=r.kind, severity="warn", source=r.source, event_type=r.event_type,
                             field=r.field, app_version=r.app_version, events=r.events,
                             first_seen=r.first_seen, last_seen=r.last_seen, fix_mode=RECOVERABLE[r.kind]))
    norm = lambda x: "".join(ch for ch in str(x).lower() if ch.isalnum())
    for m in [r for r in rows if r["kind"] == "MISSING_REQUIRED"]:
        for n in [r for r in rows if r["kind"] == "NEW_FIELD" and not r.get("_drop")]:
            if (m["source"], m["event_type"], m["app_version"]) == (n["source"], n["event_type"], n["app_version"]) \
                    and norm(m["field"]) == norm(n["field"]):
                m.update(kind="FIELD_RENAMED", rename_from=n["field"], fix_mode="rename")
                n["_drop"] = True
    rows = [r for r in rows if not r.get("_drop")]
    for r in rows:
        r.setdefault("rename_from", None)
    df = pd.DataFrame(rows)
    if df.empty:
        return pd.DataFrame(columns=["drift_id", "kind", "severity", "source", "event_type", "field",
                                     "app_version", "events", "pct_of_type", "first_seen", "last_seen", "fix_mode", "rename_from"])
    df["pct_of_type"] = [round(100 * e / base.get((s, t), 1), 2)
                         for e, s, t in zip(df.events, df.source, df.event_type)]
    df = df.sort_values(["severity", "events"], ascending=[True, False]).reset_index(drop=True)
    # Stable ids (hash of the drift signature) so approvals and audit trails survive renumbering.
    df.insert(0, "drift_id", ["D-" + hashlib.sha1(f"{r.kind}|{r.source}|{r.event_type}|{r.field}|{r.app_version}".encode())
                              .hexdigest()[:5] for r in df.itertuples()])
    return df


def propose_fix(store, drift_id: str) -> dict:
    """Deterministic, reviewable fix proposal. Never applied without human approval."""
    d = store.drift
    row = d[d.drift_id == drift_id]
    if row.empty:
        return {"error": f"unknown drift_id {drift_id}"}
    r = row.iloc[0]
    from .lineage import impact_for_field
    hook = getattr(store, "impact_fn", None)
    impact = hook(r.event_type, r.field) if hook else (impact_for_field(r.field) if r.field not in (None, "*") else {})
    fix = dict(fix_id=f"FIX-{drift_id}", drift_id=drift_id, kind=r.kind, event_type=r.event_type,
               field=r.field, events_affected=int(r.events), requires_approval=True, downstream_impact=impact)
    if r.kind == "TYPE_CHANGE":
        fix.update(action="coerce", description=f"Coerce '{r.field}' string -> number at Bronze for {r.event_type} "
                   f"(emitted by app_version {r.app_version}) and replay quarantined events.",
                   risk="low: lossless for numeric strings; non-numeric values stay quarantined",
                   owner="data-engineering", recoverable=True)
    elif r.kind == "ENUM_VIOLATION":
        val = _extract_value(r.field, store.quarantine, drift_id, r)
        fix.update(action="extend_enum", values=val,
                   description=f"Add {val} to the allowed values of '{r.field}' in {r.event_type} schema (new version) and replay.",
                   risk="low: additive schema change; confirm with product that the value is intentional",
                   owner="data-engineering + product", recoverable=True)
    elif r.kind == "FIELD_RENAMED":
        fix.update(action="rename_field", rename_from=r.rename_from,
                   description=f"Map renamed field '{r.rename_from}' back to '{r.field}' for {r.event_type} "
                               f"(app_version {r.app_version}) and replay quarantined events.",
                   risk="low: lossless rename; confirm the upstream rename is intentional and update the contract if so",
                   owner=f"{r.source} app team + data-engineering", recoverable=True)
    elif r.kind == "NEW_FIELD":
        fix.update(action="register_field",
                   description=f"Register '{r.field}' as an optional attribute of {r.event_type}.",
                   risk="low: additive, optional", owner="data-engineering", recoverable=True)
    else:
        fix.update(action="escalate",
                   description=f"Cannot be repaired downstream: '{r.field}' never arrived. Raise a defect with the "
                               f"{r.source} owners and request a re-send after the fix.",
                   risk="none (no data change)", owner=f"{r.source} platform team", recoverable=False)
    return fix


def _extract_value(field, quarantine, drift_id, r):
    sub = quarantine[quarantine.event_type == r.event_type]
    vals = {p.get(field) for p, errs in zip(sub.payload, sub.errors)
            if isinstance(p, dict) and ("ENUM_VIOLATION", field) in errs and p.get(field) is not None}
    return sorted(vals)


def apply_fix(store, fix: dict) -> dict:
    """Human-approved fix: patch registry/rules, replay quarantine, report the delta."""
    before_q, before_b = len(store.quarantine), len(store.bronze)
    et, field, action = fix["event_type"], fix["field"], fix["action"]
    if action == "rename_field":
        store.coerce_rules[(et, fix["rename_from"])] = f"rename:{field}"
        store.registry.register(et, lambda s: None, f"map renamed '{fix['rename_from']}' -> '{field}' (approved {fix['fix_id']})")
    elif action == "coerce":
        store.coerce_rules[(et, field)] = "number"
        store.registry.register(et, lambda s: None, f"coerce '{field}' string->number (approved {fix['fix_id']})")
    elif action == "extend_enum":
        def m(s):
            s["properties"][field]["enum"] = sorted(set(s["properties"][field]["enum"]) | set(fix["values"]))
        store.registry.register(et, m, f"extend enum '{field}' +{fix['values']} (approved {fix['fix_id']})")
    elif action == "register_field":
        def m(s):
            s["properties"][field] = {"type": "string"}
        store.registry.register(et, m, f"register optional '{field}' (approved {fix['fix_id']})")
    elif action == "escalate":
        store.audit.append(dict(ts=pd.Timestamp.utcnow().isoformat(), action="ESCALATION", fix_id=fix["fix_id"],
                                detail=fix["description"], owner=fix["owner"]))
        return dict(fix_id=fix["fix_id"], action=action, recovered=0, status="escalated")
    store.invalidate()
    recovered = len(store.bronze) - before_b
    res = dict(fix_id=fix["fix_id"], action=action, recovered=int(recovered),
               quarantine_before=before_q, quarantine_after=len(store.quarantine), status="applied+replayed")
    store.replay_log.append(res)
    store.audit.append({**res, "ts": pd.Timestamp.utcnow().isoformat(), "action": "FIX_APPLIED", "fix_action": action})
    return res


def repair_preview(store, fix: dict, n: int = 3) -> dict:
    """Show the proposed transformation on real quarantined records BEFORE anything is changed."""
    import copy
    et, field, action = fix["event_type"], fix["field"], fix["action"]
    q = store.quarantine
    if q is None or q.empty:
        return dict(samples=[], would_recover=0, remaining=0, total=0)
    rules, reg = dict(store.coerce_rules), copy.deepcopy(store.registry)
    if action == "coerce":
        rules[(et, field)] = "number"
    elif action == "rename_field":
        rules[(et, fix["rename_from"])] = f"rename:{field}"
    elif action == "extend_enum":
        reg.register(et, lambda s: s["properties"][field].__setitem__("enum", sorted(set(s["properties"][field]["enum"]) | set(fix["values"]))), "preview")
    elif action == "register_field":
        reg.register(et, lambda s: s["properties"].__setitem__(field, {"type": "string"}), "preview")
    keys = {field, fix.get("rename_from")} - {None}
    sub = q[(q.event_type == et) & q.errors.map(lambda e: any(f == field for _, f in e))]
    ok = 0
    samples = []
    for r in sub.itertuples():
        after, _ = _apply_coercion(et, r.payload, rules) if isinstance(r.payload, dict) else (r.payload, False)
        issues = [i for i in validate_payload(reg.current(et), after) if i["severity"] == "error"]
        ok += not issues
        if len(samples) < n:
            pick = lambda d: {k: d.get(k) for k in sorted(set(d) & (keys | {"order_id", "offer_id", "offerId"}))} if isinstance(d, dict) else d
            samples.append(dict(event_id=r.event_id, before=pick(r.payload), after=pick(after), valid_after=not issues,
                                remaining_issues=[i["detail"] for i in issues]))
    return dict(samples=samples, would_recover=int(ok), remaining=int(len(sub) - ok), total=int(len(sub)))


def heal_all(store, approved_by: str = "human") -> list[dict]:
    """Apply every auto-recoverable fix a human has approved: loss replays first, then schema fixes.
    Ids are re-read each round because applying one fix changes the tables the others derive from."""
    from .loss import apply_loss_fix, propose_loss_fix
    done, skipped = [], set()
    for _ in range(30):
        nxt = None
        for inc in getattr(store, "incidents", []):
            if inc["incident_id"] in skipped:
                continue
            fx = propose_loss_fix(store, inc["incident_id"])
            if fx.get("recoverable"):
                nxt = ("loss", fx); break
        if nxt is None:
            fx = next((f for f in (propose_fix(store, d) for d in store.drift.drift_id) if f.get("recoverable")), None)
            if fx:
                nxt = ("schema", fx)
        if nxt is None:
            break
        res = (apply_loss_fix if nxt[0] == "loss" else apply_fix)(store, nxt[1])
        res["approved_by"] = approved_by
        done.append(res)
    return done
