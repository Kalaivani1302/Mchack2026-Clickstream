"""Source connectors: how ANY source gets into Sentinel without writing code ("any source in").

A connector is a small declarative mapping from a source's own payload to the one canonical event envelope. The gateway exposes each preset at
POST /v1/connect/<name>; the connector also registers what the source says it sent (the manifest), so loss after the connector is still detected.
Ids are derived from the source's own record key, so a retried batch is recognised as a replay, never counted twice.

Add a source: write a spec (see PRESETS) or load one from JSON. Nothing else changes.
"""
from __future__ import annotations

import hashlib
from datetime import datetime, timezone

from . import ids
from .sqlutil import ts as _ts


def stable_id(source: str, key) -> str:
    """16 digits derived from (source, record key): the same record always gets the same id."""
    n = 10 ** 15 + int(hashlib.sha256(f"{source}|{key}".encode()).hexdigest(), 16) % (9 * 10 ** 15)      # 16 digits, never a leading zero
    return str(n)


def _pick(rec: dict, spec, default=None):
    """spec: a field name, or {'const': x}, or {'field': f, 'map': {...}, 'default': d}."""
    if spec is None:
        return default
    if isinstance(spec, str):
        return rec.get(spec, default)
    if "const" in spec:
        return spec["const"]
    v = rec.get(spec["field"])
    if "map" in spec:
        return spec["map"].get(v, spec.get("default", default))
    return default if v is None else v


def _to_dt(v, unit: str):
    if v is None:
        raise ValueError("no timestamp")
    if unit == "ms":
        return datetime.fromtimestamp(float(v) / 1000, timezone.utc)
    if unit == "s":
        return datetime.fromtimestamp(float(v), timezone.utc)
    d = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


class MappingConnector:
    def __init__(self, spec: dict):
        self.spec = spec
        self.name, self.source = spec["name"], spec["source"]

    def normalize(self, body) -> tuple[list, list, list]:
        """(events, manifest rows, rejected). A bad record is reported with a reason, never silently dropped and never fatal to the batch."""
        sp = self.spec
        recs = body if isinstance(body, list) else body.get(sp["records"], []) if isinstance(body, dict) else []
        events, manifest, rejected = [], [], []
        for n, rec in enumerate(recs):
            try:
                et = _pick(rec, sp["event_type"])
                if not et:
                    raise ValueError("unmapped event type: " + str(rec.get(sp["event_type"].get("field", "")) if isinstance(sp["event_type"], dict) else ""))
                when = _to_dt(rec.get(sp["ts"]), sp.get("ts_unit", "iso"))
                user = _pick(rec, sp["user"])
                if not user:
                    raise ValueError("no customer reference")
                region = _pick(rec, sp.get("region"), "US")
                key = _pick(rec, sp.get("event_key"))
                eid = stable_id(self.source, key) if key is not None else ids.new_event_id(when)
                payload = {k: _pick(rec, v) for k, v in sp["payload"].items()}
                payload = {k: v for k, v in payload.items() if v is not None}
                for k, v in sp.get("defaults", {}).items():
                    payload.setdefault(k, v)
                for k in (sp.get("nested") and [sp["nested"]] or []):
                    payload.update({a: b for a, b in (rec.get(k) or {}).items() if a not in payload})
                ev = dict(event_id=eid, event_type=et, ts=when.strftime("%Y-%m-%dT%H:%M:%S.") + f"{when.microsecond // 1000:03d}Z", user_id=str(user), region=region,
                          schema_version=1, payload=payload)
                events.append(ev)
                manifest.append(dict(event_id=eid, event_type=et, ts=ev["ts"], user_id=ev["user_id"], region=region, channel=payload.get("channel"),
                                     amount=payload.get("order_total") if et == "order_completed" else None, currency=payload.get("currency"), order_id=payload.get("order_id"),
                                     offer_id=payload.get("offer_id"), campaign_id=payload.get("campaign_id"), message_id=payload.get("message_id")))
            except Exception as e:
                rejected.append(dict(index=n, reason=f"{type(e).__name__}: {e}"))
        return events, manifest, rejected


PRESETS = {
    "pos_receipts": MappingConnector(dict(
        name="pos_receipts", source="pos", records="receipts", event_type=dict(const="order_completed"), ts="closed_at", user="loyalty_ref",
        region=dict(field="country", map={"USA": "US", "CAN": "CA", "US": "US", "CA": "CA"}, default="US"), event_key="receipt_no",
        payload=dict(order_id="receipt_no", order_total="total", currency="currency", store_id="store", device_id="terminal", channel=dict(const="pos")),
        defaults=dict(app_version="pos-1.0"))),
    "cdp_batch": MappingConnector(dict(
        name="cdp_batch", source="mobile_app", records="events", ts="timestamp_unixtime_ms", ts_unit="ms", user="mpid", region=dict(field="region", default="US"),
        event_type=dict(field="event_name", map={"Offer Viewed": "offer_viewed", "Offer Activated": "offer_activated", "Order Completed": "order_completed"}),
        event_key="event_guid", payload={}, nested="custom_attributes", defaults=dict(app_version="cdp-1.0", device_id="cdp"))),
}
