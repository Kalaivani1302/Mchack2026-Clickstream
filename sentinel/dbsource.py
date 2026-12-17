"""Read the warehouse (DuckDB, or SQLite in tests) into the same DataFrames the file-based reader produces,
so the Event Loss Radar, KPI, audience gate and schema repair run unchanged on database data."""
from __future__ import annotations

import json

import pandas as pd

from .reconcile import ATT_COLS, MAN_COLS


def _frame(conn, sql: str) -> pd.DataFrame:
    cur = conn.execute(sql)
    return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])


def _sid(v):
    return None if v is None or (isinstance(v, float) and v != v) else str(int(v))


def _dt(s):
    return pd.to_datetime(s, errors="coerce")


def load_live_db(conn) -> dict:
    man = _frame(conn, "SELECT source, event_id, event_type, event_ts AS ts, user_id, region, amount, currency, order_id, offer_id, campaign_id, "
                       "channel, message_id FROM manifest")
    man["event_id"], man["ts"] = man.event_id.map(_sid), _dt(man.ts)
    att = _frame(conn, "SELECT request_id, event_id, event_type, source, status, note, attempt_ts AS ts_attempt FROM gateway_attempts")
    att["event_id"], att["ts_attempt"] = att.event_id.map(_sid), _dt(att.ts_attempt)
    kaf = _frame(conn, "SELECT event_id, event_type, source, user_id, kafka_partition, kafka_offset, kafka_ts AS ts_kafka FROM kafka_log")
    kaf["event_id"], kaf["ts_kafka"] = kaf.event_id.map(_sid), _dt(kaf.ts_kafka)
    kaf = kaf.rename(columns={"kafka_partition": "partition", "kafka_offset": "offset"})
    wh = _frame(conn, "SELECT event_id, event_type, source, user_id, region, event_ts AS ts, payload, kafka_partition, kafka_offset, landed_at, landing_id "
                      "FROM raw_events")
    wh["event_id"], wh["ts"], wh["landed_at"] = wh.event_id.map(_sid), _dt(wh.ts), _dt(wh.landed_at)
    wh["payload"] = wh.payload.map(lambda v: json.loads(v) if isinstance(v, str) else v)
    wh = wh.rename(columns={"kafka_partition": "partition", "kafka_offset": "offset"})
    con = _frame(conn, "SELECT user_id, region, purpose, status, effective_at FROM consent_log")
    con["effective_at"] = _dt(con.effective_at)
    return dict(manifest=man.reindex(columns=MAN_COLS), attempts=att.reindex(columns=ATT_COLS), kafka=kaf, warehouse=wh, consent=con)


def db_summary(conn) -> dict:
    """Row counts and freshness, so the screen can show where its data came from."""
    n = lambda t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
    last = conn.execute("SELECT MAX(landed_at) FROM raw_events").fetchone()[0]
    return dict(manifest=n("manifest"), attempts=n("gateway_attempts"), kafka_log=n("kafka_log"), raw_events=n("raw_events"),
                dead_letter=n("dead_letter"), last_landed=str(last) if last else None)
