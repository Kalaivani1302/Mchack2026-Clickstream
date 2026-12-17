"""Load the JSONL stage logs into any DB-API connection (DuckDB or SQLite). Idempotent: INSERT OR IGNORE on the primary keys.

    import duckdb; from sql.load_jsonl import load_samples
    con = duckdb.connect("sentinel.duckdb"); con.execute(open("sql/schema.sql").read()); load_samples(con, "data/samples")
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from sentinel.sqlutil import bi, js, ts  # noqa: E402,F401

TABLES = ("recon_settings", "manifest", "gateway_attempts", "kafka_log", "raw_events", "bronze_events", "quarantine", "consent_log")


def rows(path: Path):
    return [json.loads(l) for l in path.read_text().splitlines() if l.strip()] if path.exists() else []


def _ins(conn, table: str, cols: list, data: list):
    if data:
        conn.executemany(f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})", data)


def load_samples(conn, folder, topic: str = "clickstream-ingestion", replace: bool = True):
    d = Path(folder)
    if replace:
        for t in TABLES:
            conn.execute(f"DELETE FROM {t}")
    meta = json.loads((d / "expected_states.json").read_text())
    _ins(conn, "recon_settings", ["grace_s", "as_of"], [(meta["grace_s"], ts(meta["as_of"]))])
    _ins(conn, "manifest", ["event_id", "source", "event_type", "event_ts", "user_id", "region", "amount", "currency", "order_id", "offer_id", "campaign_id",
                            "channel", "message_id"],
         [(bi(r["event_id"]), r["source"], r["event_type"], ts(r["ts"]), r.get("user_id"), r.get("region"), r.get("amount"), r.get("currency"),
           r.get("order_id"), r.get("offer_id"), r.get("campaign_id"), r.get("channel"), r.get("message_id")) for r in rows(d / "manifest.jsonl")])
    _ins(conn, "gateway_attempts", ["request_id", "event_id", "event_type", "source", "status", "note", "attempt_ts"],
         [(r["request_id"], bi(r.get("event_id")), r.get("event_type"), r.get("source"), r["status"], r.get("note"), ts(r["ts_attempt"]))
          for r in rows(d / "attempts.jsonl")])
    _ins(conn, "kafka_log", ["kafka_topic", "kafka_partition", "kafka_offset", "event_id", "event_type", "source", "user_id", "kafka_ts"],
         [(r.get("topic") or topic, r["partition"], r["offset"], bi(r["event"]["event_id"]), r["event"]["event_type"], r["event"].get("source"),
           r["event"].get("user_id"), ts(r["ts_kafka"])) for r in rows(d / "kafka.jsonl")])
    _ins(conn, "raw_events", ["landing_id", "kafka_topic", "kafka_partition", "kafka_offset", "event_id", "source", "event_type", "channel",
                              "event_ts", "user_id", "region", "schema_version", "payload", "landed_at"],
         [(r["landing_id"], topic, r["partition"], r["offset"], bi(r["event"]["event_id"]), r["event"].get("source"), r["event"]["event_type"],
           (r["event"].get("payload") or {}).get("channel"), ts(r["event"]["ts"]), r["event"].get("user_id"), r["event"].get("region"), r["event"].get("schema_version"),
           js(r["event"].get("payload")), ts(r["landed_at"])) for r in rows(d / "warehouse.jsonl")])
    core = ["offer_id", "campaign_id", "message_id", "variant_id", "audience_id", "journey_id", "locale", "placement", "order_id", "order_total",
            "currency", "store_id", "channel", "items_count", "points", "ledger_id", "tier", "app_version", "device_id"]
    base = {"event_id", "source", "event_type", "ts", "user_id", "region", "healed"}
    _ins(conn, "bronze_events", ["event_id", "source", "event_type", "event_ts", "user_id", "region"] + core + ["attributes", "healed"],
         [(bi(r["event_id"]), r["source"], r["event_type"], ts(r["ts"]), r.get("user_id"), r.get("region")) + tuple(r.get(c) for c in core)
          + (js({k: v for k, v in r.items() if k not in base and k not in core}) if any(k not in base and k not in core for k in r) else None,
             bool(r.get("healed"))) for r in rows(d / "bronze_events.jsonl")])
    _ins(conn, "quarantine", ["event_id", "source", "event_type", "event_ts", "user_id", "region", "reason_code", "field", "detail", "errors",
                              "app_version", "fix_mode", "payload", "status"],
         [(bi(r["event_id"]), r.get("source"), r.get("event_type"), ts(r.get("ts")), r.get("user_id"), r.get("region"), r["reason_code"], r.get("field"),
           r.get("detail"), js(r.get("errors")), r.get("app_version"), r.get("fix_mode"), js(r.get("payload")), "open")
          for r in rows(d / "quarantine.jsonl")])
    _ins(conn, "consent_log", ["user_id", "region", "purpose", "status", "effective_at"],
         [(r["user_id"], r.get("region"), r["purpose"], r["status"], ts(r["effective_at"])) for r in rows(d / "consent.jsonl")])
    return {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in TABLES}


def _clean(v):
    """JSON-safe: NaN -> None, 3.0 -> 3, Timestamps -> text."""
    if isinstance(v, float):
        return None if v != v else (int(v) if v.is_integer() and abs(v) < 1e15 else v)
    if isinstance(v, dict):
        return {k: _clean(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_clean(x) for x in v]
    return str(v) if v.__class__.__name__ in ("Timestamp", "NaTType") else v


def snapshot_live(data_dir, out_dir, grace_s: int = 60, now=None) -> Path:
    """Turn the gateway's live logs into the file layout load_samples() reads: the five stage logs, plus Bronze and Quarantine
    as Sentinel validates them, plus the reconciliation settings. Lets you build a DuckDB database from real pipeline output."""
    import pandas as pd
    from sentinel.live import LiveStore
    src, out = Path(data_dir), Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    for name in ("manifest", "attempts", "kafka", "warehouse", "consent"):
        f = src / f"{name}.jsonl"
        (out / f"{name}.jsonl").write_text(f.read_text() if f.exists() else "")
    ls = LiveStore(src)
    dump = lambda name, rows: (out / name).write_text("".join(json.dumps(_clean(r), default=str, separators=(",", ":")) + "\n" for r in rows))
    dump("bronze_events.jsonl", [{c: v for c, v in r.items() if v is not None and v == v} | {"healed": bool(r.get("healed"))} for r in ls.bronze.to_dict("records")])
    dump("quarantine.jsonl", ls.quarantine.to_dict("records"))
    now = pd.Timestamp(now) if now is not None else pd.Timestamp.now("UTC").tz_localize(None)
    (out / "expected_states.json").write_text(json.dumps({"as_of": now.strftime("%Y-%m-%d %H:%M:%S"), "grace_s": grace_s}))
    return out
