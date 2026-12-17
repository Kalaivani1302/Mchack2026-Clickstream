#!/usr/bin/env python3
"""
Sentinel Consumer — Gateway JSONL logs → DuckDB (continuous sync).

The Confluent Cloud REST Proxy v3 endpoint used by this project supports
producing only (port 443, /kafka/v3/). Consuming requires either the native
protocol (port 9092, often blocked) or a separately deployed REST Proxy v2.

This consumer uses the gateway's real-time JSONL stage logs as its source —
the same data that would have come from Kafka — and syncs them into DuckDB
continuously.  It is idempotent: re-running it never creates duplicates.

Usage:
    python kafka_rest_consumer.py              # run continuously (Ctrl+C to stop)
    python kafka_rest_consumer.py --once       # sync current files then exit
    python kafka_rest_consumer.py --status     # show counts then exit

The dashboard will reflect new events within one poll cycle (default 5 s).
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from sentinel.envfile import load_env_file
load_env_file()

from sentinel.warehouse import DEFAULT_URL, Warehouse
from sentinel.sqlutil import bi, js, ts

# ── config ────────────────────────────────────────────────────────────────────
DB_URL   = os.getenv("SENTINEL_DB_URL") or os.getenv("SENTINEL_DB") or DEFAULT_URL
LIVE_DIR = ROOT / "data" / "live"
POLL_S   = int(os.getenv("CONSUMER_POLL_S", "5"))       # seconds between sync passes
STATE_FILE = ROOT / "data" / ".consumer_state.json"     # tracks last-seen row count per file


# ── state: track how many rows we've already loaded per file ─────────────────
def load_state() -> dict:
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text())
        except Exception:
            pass
    return {}


def save_state(state: dict):
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(state))


# ── JSONL readers ─────────────────────────────────────────────────────────────
def read_new_rows(path: Path, seen: int) -> tuple[list[dict], int]:
    """Return only the rows added since `seen`, plus the new total row count."""
    if not path.exists():
        return [], seen
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    new_lines = lines[seen:]
    rows = []
    for line in new_lines:
        line = line.strip()
        if line:
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    return rows, len(lines)


# ── DuckDB writers (idempotent INSERT OR IGNORE) ──────────────────────────────
def sync_manifest(conn, rows: list[dict]) -> int:
    n = 0
    for r in rows:
        try:
            conn.execute("""
                INSERT OR IGNORE INTO manifest
                    (event_id, source, event_type, event_ts, user_id, region,
                     amount, currency, order_id, offer_id, campaign_id, channel, message_id)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (
                bi(r.get("event_id")), r.get("source"), r.get("event_type"),
                ts(r.get("ts")), r.get("user_id"), r.get("region"),
                r.get("amount"), r.get("currency"), r.get("order_id"),
                r.get("offer_id"), r.get("campaign_id"), r.get("channel"),
                r.get("message_id"),
            ))
            n += 1
        except Exception as e:
            pass
    return n


def sync_attempts(conn, rows: list[dict]) -> int:
    n = 0
    for r in rows:
        try:
            conn.execute("""
                INSERT OR IGNORE INTO gateway_attempts
                    (request_id, event_id, event_type, source, status, note, attempt_ts)
                VALUES (?,?,?,?,?,?,?)
            """, (
                r.get("request_id"), bi(r.get("event_id")), r.get("event_type"),
                r.get("source"), r.get("status"), r.get("note"),
                ts(r.get("ts_attempt")),
            ))
            n += 1
        except Exception:
            pass
    return n


def sync_kafka(conn, rows: list[dict], topic: str) -> int:
    n = 0
    for r in rows:
        try:
            ev = r.get("event", {})
            conn.execute("""
                INSERT OR IGNORE INTO kafka_log
                    (kafka_topic, kafka_partition, kafka_offset, event_id,
                     event_type, source, user_id, kafka_ts)
                VALUES (?,?,?,?,?,?,?,?)
            """, (
                r.get("topic") or topic, r.get("partition"), r.get("offset"),
                bi(ev.get("event_id")), ev.get("event_type"), ev.get("source"),
                ev.get("user_id"), ts(r.get("ts_kafka")),
            ))
            n += 1
        except Exception:
            pass
    return n


def sync_warehouse(conn, rows: list[dict], topic: str) -> int:
    n = 0
    for r in rows:
        try:
            ev = r.get("event", {})
            payload = ev.get("payload", {}) or {}
            landing_id = r.get("landing_id", f"{r.get('partition')}-{r.get('offset')}")
            conn.execute("""
                INSERT OR IGNORE INTO raw_events
                    (landing_id, kafka_topic, kafka_partition, kafka_offset,
                     event_id, source, event_type, channel,
                     event_ts, user_id, region, schema_version, payload, landed_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (
                landing_id, r.get("topic") or topic,
                r.get("partition"), r.get("offset"),
                bi(ev.get("event_id")), ev.get("source"), ev.get("event_type"),
                payload.get("channel"), ts(ev.get("ts")),
                ev.get("user_id"), ev.get("region"),
                ev.get("schema_version", 1),
                js(payload),
                ts(r.get("landed_at")),
            ))
            n += 1
        except Exception:
            pass
    return n


def sync_consent(conn, rows: list[dict]) -> int:
    n = 0
    for r in rows:
        try:
            conn.execute("""
                INSERT OR IGNORE INTO consent_log
                    (user_id, region, purpose, status, effective_at)
                VALUES (?,?,?,?,?)
            """, (
                r.get("user_id"), r.get("region"), r.get("purpose"),
                r.get("status"), ts(r.get("effective_at")),
            ))
            n += 1
        except Exception:
            pass
    return n


def run_bronze(wh: Warehouse) -> tuple[int, int]:
    """Rerun Sentinel's Bronze validation and refresh bronze_events + quarantine."""
    try:
        from sentinel.live import LiveStore
        from sentinel.decide import live_bronze
        from sentinel.journey import registry

        ls = LiveStore.from_duckdb(wh.path)
        reg = registry()
        bronze, quarantine, _ = live_bronze(ls.st, reg, {})

        core = ["offer_id","campaign_id","message_id","variant_id","audience_id","journey_id",
                "locale","placement","order_id","order_total","currency","store_id","channel",
                "items_count","points","ledger_id","tier","app_version","device_id"]
        base_keys = {"event_id","source","event_type","ts","user_id","region","healed"}

        with wh.tx() as conn:
            conn.execute("DELETE FROM bronze_events")
            conn.execute("DELETE FROM quarantine")

            for _, row in bronze.iterrows():
                r = row.to_dict()
                extra = {k: v for k, v in r.items() if k not in base_keys and k not in core}
                try:
                    conn.execute(
                        f"INSERT OR IGNORE INTO bronze_events "
                        f"(event_id, source, event_type, event_ts, user_id, region, "
                        f"{', '.join(core)}, attributes, healed) "
                        f"VALUES ({', '.join(['?']*(len(core)+6))})",
                        (bi(r.get("event_id")), r.get("source"), r.get("event_type"),
                         ts(r.get("ts")), r.get("user_id"), r.get("region")) +
                        tuple(r.get(c) for c in core) +
                        (js(extra) if extra else None, bool(r.get("healed")))
                    )
                except Exception:
                    pass

            for _, row in quarantine.iterrows():
                r = row.to_dict()
                try:
                    conn.execute("""
                        INSERT OR IGNORE INTO quarantine
                            (event_id, source, event_type, event_ts, user_id, region,
                             reason_code, field, detail, errors, app_version,
                             fix_mode, payload, status)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    """, (
                        bi(r.get("event_id")), r.get("source"), r.get("event_type"),
                        ts(r.get("ts")), r.get("user_id"), r.get("region"),
                        r.get("reason_code"), r.get("field"), r.get("detail"),
                        js(r.get("errors")), r.get("app_version"),
                        r.get("fix_mode"), js(r.get("payload")), "open",
                    ))
                except Exception:
                    pass

        return len(bronze), len(quarantine)
    except Exception as e:
        print(f"  bronze error: {e}")
        return 0, 0


def show_status(wh: Warehouse):
    with wh.session() as conn:
        print("DuckDB table counts:")
        for t in ("manifest","gateway_attempts","kafka_log","raw_events","bronze_events","quarantine"):
            try:
                n = conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                print(f"  {t:25s}: {n:,}")
            except Exception as e:
                print(f"  {t:25s}: ERROR {e}")
    print("\nJSONL file row counts:")
    for name in ("manifest","attempts","kafka","warehouse","consent"):
        p = LIVE_DIR / f"{name}.jsonl"
        if p.exists():
            n = len(p.read_text().splitlines())
            print(f"  {name+'.jsonl':25s}: {n:,}")


def sync_once(wh: Warehouse, state: dict) -> tuple[dict, dict]:
    """One sync pass. Returns updated state and counts dict."""
    events_topic   = os.getenv("KAFKA_EVENTS_TOPIC",   "clickstream-ingestion")
    manifest_topic = os.getenv("KAFKA_MANIFEST_TOPIC", "clickstream-manifest")
    counts = {}

    with wh.tx() as conn:
        rows, state["manifest"] = read_new_rows(LIVE_DIR / "manifest.jsonl",  state.get("manifest", 0))
        counts["manifest"] = sync_manifest(conn, rows)

        rows, state["attempts"] = read_new_rows(LIVE_DIR / "attempts.jsonl",  state.get("attempts", 0))
        counts["attempts"] = sync_attempts(conn, rows)

        rows, state["kafka"] = read_new_rows(LIVE_DIR / "kafka.jsonl",        state.get("kafka", 0))
        counts["kafka"] = sync_kafka(conn, rows, events_topic)

        rows, state["warehouse"] = read_new_rows(LIVE_DIR / "warehouse.jsonl", state.get("warehouse", 0))
        counts["raw_events"] = sync_warehouse(conn, rows, events_topic)

        rows, state["consent"] = read_new_rows(LIVE_DIR / "consent.jsonl",    state.get("consent", 0))
        counts["consent"] = sync_consent(conn, rows)

    return state, counts


def run(once: bool = False, status: bool = False):
    wh = Warehouse(DB_URL)
    wh.ensure_schema()

    print("Sentinel Consumer  (JSONL → DuckDB)")
    print(f"  Live dir  : {LIVE_DIR}")
    print(f"  DuckDB    : {DB_URL}")
    print(f"  Poll every: {POLL_S}s")
    print()

    if status:
        show_status(wh)
        return 0

    state = load_state()
    total = {k: 0 for k in ("manifest","attempts","kafka","raw_events","consent")}
    pass_num = 0

    try:
        while True:
            pass_num += 1
            state, counts = sync_once(wh, state)
            save_state(state)

            new_rows = sum(counts.values())
            if new_rows > 0:
                b, q = run_bronze(wh)
                now = datetime.now().strftime("%H:%M:%S")
                for k, v in counts.items():
                    total[k] = total.get(k, 0) + v
                print(
                    f"[{now}] pass #{pass_num}  "
                    f"+manifest={counts['manifest']}  "
                    f"+events={counts['raw_events']}  "
                    f"+kafka={counts['kafka']}  "
                    f"→ bronze={b}  quarantine={q}"
                )
            elif pass_num % 12 == 0:
                # Print a heartbeat every minute so the user knows it's alive
                now = datetime.now().strftime("%H:%M:%S")
                print(f"[{now}] heartbeat — no new rows  (totals: {total})")

            if once:
                break
            time.sleep(POLL_S)

    except KeyboardInterrupt:
        print("\nStopped.")

    # Final status
    print()
    show_status(wh)
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Sentinel Consumer: gateway JSONL → DuckDB")
    ap.add_argument("--once",   action="store_true", help="sync once then exit")
    ap.add_argument("--status", action="store_true", help="show counts then exit")
    ap.add_argument("--reset",  action="store_true", help="clear consumer state and reload everything from scratch")
    a = ap.parse_args()

    if a.reset:
        if STATE_FILE.exists():
            STATE_FILE.unlink()
            print("Consumer state reset — will reload all rows from scratch.")

    sys.exit(run(once=a.once, status=a.status))
