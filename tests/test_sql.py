"""The SQL schema and views reproduce the Python reconciler's answer for every sample event.

Runs on SQLite always (the DDL and the views are written to be portable; time arithmetic is translated).
If `duckdb` is installed it ALSO runs the unmodified DuckDB SQL natively, which is the real target.
"""
from __future__ import annotations

import json
import re
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from sql.load_jsonl import load_samples  # noqa: E402

SAMPLES = ROOT / "data" / "samples"
SCHEMA = (ROOT / "sql" / "schema.sql").read_text()
VIEWS = (ROOT / "sql" / "views_duckdb.sql").read_text()
META = json.loads((SAMPLES / "expected_states.json").read_text())
EXPECTED, R = META["states"], META["roles"]          # R: role -> 16-digit event id (a string); the database stores it as BIGINT
ID = lambda role: int(R[role])


def _sqlite_views(sql: str) -> str:
    """Translate the only DuckDB-specific construct (date_diff in milliseconds) to SQLite."""
    return re.sub(r"date_diff\('millisecond',\s*([\w.]+),\s*([\w.]+)\)\s*/\s*1000\.0", r"((julianday(\2) - julianday(\1)) * 86400.0)", sql)


def sqlite_db():
    c = sqlite3.connect(":memory:")
    c.executescript(SCHEMA)
    load_samples(c, SAMPLES)
    c.executescript(_sqlite_views(VIEWS))
    return c


def duckdb_db():
    import duckdb
    c = duckdb.connect(":memory:")
    c.execute(SCHEMA)
    load_samples(c, SAMPLES)
    c.execute(VIEWS)
    return c


def backends():
    out = [("sqlite", sqlite_db)]
    try:
        import duckdb  # noqa: F401
        out.append(("duckdb", duckdb_db))
    except ImportError:
        pass
    return out


def q(c, sql):
    return c.execute(sql).fetchall()


def test_tables_load_with_expected_row_counts():
    for name, build in backends():
        c = build()
        n = lambda t: q(c, f"SELECT COUNT(*) FROM {t}")[0][0]
        assert (n("manifest"), n("gateway_attempts"), n("kafka_log"), n("raw_events"), n("bronze_events"), n("quarantine"), n("consent_log")) \
            == (22, 23, 19, 18, 15, 2, 4), name
        assert q(c, "SELECT COUNT(DISTINCT event_id) FROM raw_events")[0][0] == 17, name        # one event landed twice
        assert q(c, "SELECT COUNT(*) FROM manifest WHERE event_id < 1000000000000000 OR event_id > 9999999999999999")[0][0] == 0, name   # all ids are 16 digits


def test_stage_flags_locate_the_hop_where_each_event_is_missing():
    for name, build in backends():
        c = build()
        got = {r[0]: r[1:] for r in q(c, "SELECT event_id, gw_ok, kafka_ok, landing_rows, last_status FROM v_event_stages")}
        assert got[ID("m004")] == (0, 0, 0, 429), name              # rejected at the gateway (rate limit)
        assert got[ID("m005")] == (1, 1, 0, 200), name              # accepted and in Kafka, never landed (sink drop)
        assert got[ID("p002")] == (0, 0, 0, None), name             # oversize: the gateway could not read the id
        assert got[ID("l002")] == (1, 1, 2, 200), name              # redelivered: landed twice
        assert got[ID("k006")] == (0, 0, 0, 429), name              # a campaign bounce event rejected by the campaign platform's own quota
        assert got[ID("k010")] == (1, 1, 0, 200), name              # an OPT-OUT accepted, then lost at the sink
        assert got[ID("m003")] == (1, 1, 1, 200), name


def test_sql_states_match_the_python_reconciler_for_every_event():
    for name, build in backends():
        c = build()
        got = {str(k): v for k, v in q(c, "SELECT event_id, state FROM v_event_state")}
        assert got == {k: v["state"] for k, v in EXPECTED.items()}, (name, got)
        causes = {str(r[0]): (r[1], r[2]) for r in q(c, "SELECT event_id, stage_lost, cause_code FROM v_missing_events")}
        assert causes == {k: (v["stage_lost"], v["cause"]) for k, v in EXPECTED.items() if v["state"] == "missing"}, (name, causes)
        assert len(causes) == 5, name


def test_incident_groups_split_order_value_by_trust_and_flag_lost_opt_outs():
    for name, build in backends():
        c = build()
        inc = {(r[0], r[2]): r[3:] for r in q(c, "SELECT source, stage_lost, cause_code, events, missing_orders, missing_opt_outs, "
                                                 "reporting_value_at_risk, unverified_value FROM v_loss_incidents")}
        assert inc[("pos", "GATEWAY_REJECT_UNATTRIBUTED")] == (1, 1, 0, 31.0, None), name      # trusted POS amount
        assert inc[("mobile_app", "RATE_LIMIT")] == (1, 1, 0, None, 8.0), name                  # app amount stays unverified
        assert inc[("mobile_app", "SINK_DROP")] == (1, 1, 0, None, 15.0), name
        assert inc[("campaign_platform", "RATE_LIMIT")] == (1, 0, 0, None, None), name
        assert inc[("campaign_platform", "SINK_DROP")] == (1, 0, 1, None, None), name           # the lost unsubscribe: a compliance risk


def test_missing_events_can_be_sliced_by_channel():
    for name, build in backends():
        c = build()
        got = sorted(q(c, "SELECT channel, event_type, cause_code, events FROM v_missing_by_channel"))
        assert ("email", "campaign_message_failed", "RATE_LIMIT", 1) in got, name
        assert ("sms", "campaign_message_unsubscribed", "SINK_DROP", 1) in got, name
        assert ("pos", "order_completed", "GATEWAY_REJECT_UNATTRIBUTED", 1) in got, name


def test_campaign_funnel_per_channel_shows_the_effect_of_lost_events():
    for name, build in backends():
        c = build()
        f = {r[0]: r[1:] for r in q(c, "SELECT channel, assigned, suppressed, sent, delivered, failed, opened, clicked, unsubscribed FROM v_campaign_channel_funnel")}
        assert f["email"] == (1, 0, 1, 1, 0, 1, 1, 0), name      # the email bounce was lost, so the failure count is 0 (understated)
        assert f["push"] == (0, 0, 0, 1, 1, 0, 0, 0), name
        assert f["sms"] == (0, 1, 0, 0, 0, 0, 0, 0), name        # the unsubscribe was lost: 0 opt-outs on record
        assert f["kiosk"] == (0, 0, 0, 1, 0, 0, 0, 0), name
        # the email "sent" event with a push attribute is quarantined, so it is NOT counted in the funnel
        assert q(c, f"SELECT reason_code, field FROM quarantine WHERE event_id = {ID('k012')}") == [("CHANNEL_MISMATCH", "push_provider")], name


def test_consent_is_effective_dated_and_loyalty_view_counts_credits():
    for name, build in backends():
        c = build()
        assert dict((r[0], r[1]) for r in q(c, "SELECT user_id, status FROM v_current_consent")) \
            == {"c001": "granted", "c002": "withdrawn", "c005": "granted"}, name         # c002 granted, then withdrawn
        assert sorted(q(c, "SELECT order_id, credits, points_credited, points_expected FROM v_loyalty_orders")) \
            == [("O-1001", 1, 12, 12), ("T-5001", 1, 22, 22)], name


def test_keys_make_reloads_and_re_consumes_idempotent():
    for name, build in backends():
        c = build()
        row = q(c, "SELECT landing_id, kafka_topic, kafka_partition, kafka_offset, event_id, event_type, event_ts, landed_at FROM raw_events LIMIT 1")[0]
        before = q(c, "SELECT COUNT(*) FROM raw_events")[0][0]
        c.execute("INSERT OR IGNORE INTO raw_events (landing_id, kafka_topic, kafka_partition, kafka_offset, event_id, event_type, event_ts, landed_at) "
                  "VALUES (?, ?, ?, ?, ?, ?, ?, ?)", row)                                   # the same message read again
        assert q(c, "SELECT COUNT(*) FROM raw_events")[0][0] == before, name
        try:
            c.execute(f"INSERT INTO manifest (event_id, source, event_type, event_ts) VALUES ({ID('m001')}, 'x', 'y', '2026-01-01 00:00:00.000')")
            raise AssertionError("manifest must reject a duplicate event_id")
        except AssertionError:
            raise
        except Exception:
            pass
        assert load_samples(c, SAMPLES)["manifest"] == 22, name                             # a full reload changes nothing


def test_no_reserved_words_as_column_names():
    bad = re.findall(r"^\s+(partition|offset|user|window|end|start|order|group)\s+\w+", SCHEMA, flags=re.I | re.M)
    assert not bad, bad


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for n, f in tests:
        try:
            f(); print(f"PASS  {n}")
        except Exception as e:
            import traceback; failed += 1; print(f"FAIL  {n}: {type(e).__name__}: {e}"); traceback.print_exc()
    print(f"\n{len(tests) - failed}/{len(tests)} passed   backends exercised: {[b for b, _ in backends()]}"
          + ("" if len(backends()) > 1 else "   (duckdb not installed: the native DuckDB path was NOT run)"))
    sys.exit(1 if failed else 0)
