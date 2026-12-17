"""The Kafka -> DuckDB loader. Kafka is an in-memory stand-in; the database is SQLite (the same SQL, DuckDB-only function translated).
Nothing here touches a real cluster or real DuckDB."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"

import json
import re
import sqlite3
import sys
import tempfile
import types
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from sentinel import ids  # noqa: E402
from sentinel import sink  # noqa: E402
from sentinel.sink import DatabaseLocked, MemoryBroker, SinkLoader, duckdb_opener, ensure_schema  # noqa: E402

TR = lambda sql: re.sub(r"date_diff\('millisecond',\s*([\w.]+),\s*([\w.]+)\)\s*/\s*1000\.0", r"((julianday(\2) - julianday(\1)) * 86400.0)", sql)
EV, MF = "clickstream-ingestion", "clickstream-manifest"


def sqlite_opener(path):
    @contextmanager
    def open_():
        c = sqlite3.connect(path, isolation_level=None)          # autocommit: the loader issues its own BEGIN / COMMIT
        try:
            yield c
        finally:
            c.close()
    return open_


class FakeGateway:
    """What the loader reads from the gateway: stats (faults, generations, epoch, row counts) and the two control logs."""
    def __init__(self):
        self.faults, self.reset_gen, self.reconsume_gen = dict(sink_drop_pct=0, dup_pct=0, sink_delay_s=0), 0, 0
        self.epoch = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
        self.logs = {"attempts": [], "consent": []}

    def stats(self):
        return dict(faults=self.faults, kafka=dict(reset_generation=self.reset_gen, reconsume_generation=self.reconsume_gen, epoch=self.epoch),
                    stage_rows={k: len(v) for k, v in self.logs.items()})

    def export(self, name):
        return ("\n".join(self.logs[name]) + ("\n" if self.logs[name] else "")).encode()


class Rig:
    def __init__(self, gateway=True):
        self.broker, self.path = MemoryBroker(4), str(Path(tempfile.mkdtemp()) / "t.db")
        self.opener, self.gw = sqlite_opener(self.path), (FakeGateway() if gateway else None)
        self.new_loader()

    def new_loader(self):
        self.loader = SinkLoader(self.broker.consumer("sink", [EV, MF]), self.opener, EV, MF, gateway=self.gw, say=lambda *a: None,
                                 init_schema=lambda c: ensure_schema(c, TR))

    def event(self, user="c1", t=None, **payload):
        t = t or datetime.now(timezone.utc)
        e = dict(event_id=ids.new_event_id(t), event_type="offer_viewed", ts=t.isoformat(), user_id=user, region="US", schema_version=1,
                 payload=dict(offer_id="O", campaign_id="C", channel="in_app", **payload), source="mobile_app")
        self.broker.produce(EV, user, e)
        return e

    def q(self, sql, *a):
        with self.opener() as c:
            return c.execute(sql, a).fetchall()

    def n(self, table):
        return self.q(f"SELECT COUNT(*) FROM {table}")[0][0]

    def drain(self):
        tot = {}
        for _ in range(20):
            r = self.loader.step(200, 0)
            for k, v in r.items():
                tot[k] = tot.get(k, 0) + (v if isinstance(v, int) else 0)
            if not r["messages"]:
                break
        return tot


def test_the_in_memory_kafka_keeps_order_per_partition_and_resumes_from_the_last_commit():
    b = MemoryBroker(3)
    reps = [b.produce("t", "k", {"n": i}) for i in range(4)]
    assert [r["offset"] for r in reps] == [0, 1, 2, 3] and len({r["partition"] for r in reps}) == 1      # same key, same partition, offsets advance
    c1 = b.consumer("g", ["t"])
    assert len(c1.poll(2)) == 2 and c1.poll(10)[0].offset == 2                                          # reads on from where it was
    c1.commit()
    c2 = b.consumer("g", ["t"])                                                                          # a restarted consumer in the same group
    assert c2.poll(10) == []                                                                             # everything was committed
    c3 = b.consumer("other", ["t"])
    assert len(c3.poll(10)) == 4                                                                         # a new group starts from the beginning


def test_events_and_manifest_land_with_their_kafka_position():
    r = Rig()
    e = r.event("c1", placement="home_banner")
    r.broker.produce(MF, e["event_id"], dict(event_id=e["event_id"], event_type="offer_viewed", ts=e["ts"], user_id="c1", region="US", channel="in_app", source="mobile_app"))
    res = r.drain()
    assert res["events"] == 1 and res["manifest"] == 1
    p, o = r.q("SELECT kafka_partition, kafka_offset FROM raw_events")[0]
    assert r.q("SELECT kafka_topic, kafka_partition, kafka_offset, event_id FROM kafka_log") == [(EV, p, o, int(e["event_id"]))]
    row = r.q("SELECT landing_id, channel, source, user_id, payload FROM raw_events")[0]
    assert row[0] == f"{p}-{o}" and row[1] == "in_app" and row[2] == "mobile_app" and json.loads(row[4])["placement"] == "home_banner"
    assert r.q("SELECT channel, source FROM manifest") == [("in_app", "mobile_app")]


def test_a_crash_between_the_database_write_and_the_kafka_commit_loses_nothing_and_duplicates_nothing():
    r = Rig(gateway=False)
    for i in range(5):
        r.event(f"c{i}")
    real_commit, calls = r.loader.consumer.commit, []
    r.loader.consumer.commit = lambda: (_ for _ in ()).throw(RuntimeError("process killed before the offset commit"))
    try:
        r.loader.step(200, 0)
        raise AssertionError("expected the simulated crash")
    except RuntimeError:
        pass
    assert r.n("raw_events") == 5                                                                        # the rows were written...
    r.new_loader()                                                                                       # ...but Kafka never saw the commit: a restart re-reads them
    r.drain()
    assert r.n("raw_events") == 5 and r.n("kafka_log") == 5                                              # idempotent: no duplicates
    assert r.broker.committed                                                                            # and this time the offsets were committed


def test_a_failed_database_write_is_not_committed_to_kafka_so_the_messages_are_retried():
    r = Rig(gateway=False)
    for i in range(3):
        r.event(f"c{i}")
    good = r.opener
    r.loader.db_open = lambda: (_ for _ in ()).throw(DatabaseLocked("locked"))
    try:
        r.loader.step(200, 0)
        raise AssertionError("expected a failure")
    except DatabaseLocked:
        pass
    assert not r.broker.committed                                                                        # nothing acknowledged
    r.new_loader()
    r.drain()
    assert r.n("raw_events") == 3


def test_undecodable_messages_go_to_the_dead_letter_table_and_the_loader_carries_on():
    r = Rig(gateway=False)
    r.broker.produce(EV, "k", b"{this is not json")
    r.broker.produce(EV, "k", {"event_id": 1234567890123456, "event_type": "x"})                         # an id sent as a number
    r.broker.produce(EV, "k", {"event_type": "x"})                                                       # no id at all
    r.event("c1")
    res = r.drain()
    assert res["dead"] == 3 and res["events"] == 1 and r.n("dead_letter") == 3 and r.n("raw_events") == 1
    assert "not json" in r.q("SELECT raw_value FROM dead_letter WHERE error LIKE '%JSON%' OR raw_value LIKE '%not json%'")[0][0]


def test_demo_faults_come_from_the_gateway_and_leave_evidence():
    r = Rig()
    r.gw.faults = dict(sink_drop_pct=100, dup_pct=0, sink_delay_s=0)
    r.event("c1"); r.event("c2")
    res = r.drain()
    assert res["dropped"] == 2 and r.n("kafka_log") == 2 and r.n("raw_events") == 0                      # consumed, never landed: a sink outage
    r.gw.faults = dict(sink_drop_pct=0, dup_pct=100, sink_delay_s=120)
    r.event("c3")
    r.drain()
    rows = r.q("SELECT landing_id, landed_at FROM raw_events ORDER BY landing_id")
    assert len(rows) == 2 and rows[1][0].endswith("-r")                                                  # landed twice
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    assert all(datetime.fromisoformat(l) > now + timedelta(seconds=100) for _, l in rows)                # a delay is a landing time in the future


def test_the_reconsume_approval_lands_exactly_the_missing_offsets_once():
    r = Rig()
    r.gw.faults = dict(sink_drop_pct=100, dup_pct=0, sink_delay_s=0)
    sent = [r.event(f"c{i}") for i in range(6)]
    r.drain()
    assert r.n("raw_events") == 0 and r.n("kafka_log") == 6
    r.gw.faults = dict(sink_drop_pct=0, dup_pct=0, sink_delay_s=0)
    r.gw.reconsume_gen += 1                                                                              # the human clicked "Approve: re-consume"
    res = r.drain()
    assert res["reconsumed"] == 6 and r.n("raw_events") == 6
    assert {x[0] for x in r.q("SELECT event_id FROM raw_events")} == {int(e["event_id"]) for e in sent}
    r.gw.reconsume_gen += 1
    assert r.drain()["reconsumed"] == 0 and r.n("raw_events") == 6                                       # safe to repeat


def test_a_gateway_reset_clears_the_tables_and_ignores_kafka_messages_from_before_it():
    r = Rig()
    t0 = datetime.now(timezone.utc)
    r.broker.clock = lambda: t0
    r.event("c1", t=t0); r.broker.produce(MF, "x", dict(event_id=ids.new_event_id(t0), event_type="offer_viewed", ts=t0.isoformat(), source="mobile_app"))
    r.drain()
    assert r.n("raw_events") == 1 and r.n("manifest") == 1
    r.gw.logs["attempts"].append(json.dumps(dict(request_id="r1", event_id=None, status=400, source="mobile_app", ts_attempt=t0.isoformat())))
    r.drain()
    assert r.n("gateway_attempts") == 1
    r.gw.reset_gen += 1; r.gw.logs["attempts"].clear(); r.gw.epoch = (t0 + timedelta(minutes=1)).isoformat()      # POST /admin/reset
    r.event("c-old", t=t0)                                                                               # still older than the new epoch: ignored
    res = r.drain()
    assert res["reset"] and res["skipped_old"] >= 1 and r.n("raw_events") == 0 and r.n("manifest") == 0 and r.n("gateway_attempts") == 0
    r.broker.clock = lambda: t0 + timedelta(minutes=2)
    r.event("c-new", t=t0 + timedelta(minutes=2))
    r.drain()
    assert [x[0] for x in r.q("SELECT user_id FROM raw_events")] == ["c-new"]


def test_the_gateways_control_logs_are_loaded_incrementally_and_never_twice():
    r = Rig()
    t = datetime.now(timezone.utc).isoformat()
    row = lambda i, st=200: json.dumps(dict(request_id=f"r{i}", event_id=ids.new_event_id(), event_type="offer_viewed", source="mobile_app", status=st, note="accepted", ts_attempt=t))
    r.gw.logs["attempts"] += [row(1), row(2)]
    r.gw.logs["consent"].append(json.dumps(dict(user_id="c1", region="US", purpose="marketing_email", status="granted", effective_at=t)))
    r.drain(); r.drain()
    assert (r.n("gateway_attempts"), r.n("consent_log")) == (2, 1)                                       # polled twice, loaded once
    r.gw.logs["attempts"] += [row(3, 429), '{"request_id": "half-writt']                                  # a new row and a half-written one
    r.drain()
    assert r.n("gateway_attempts") == 3 and r.q("SELECT status FROM gateway_attempts ORDER BY attempt_ts, request_id")[-1][0] in (200, 429)
    r.new_loader(); r.drain()
    assert r.n("gateway_attempts") == 3                                                                  # a restart resumes from loader_state
    r.gw.logs["attempts"][-1] = row(4)
    r.drain()
    assert r.n("gateway_attempts") == 4


def test_waiting_for_a_locked_duckdb_file_and_giving_up_with_a_clear_message():
    calls = {"n": 0}

    def connect(path, read_only=False):
        calls["n"] += 1
        if calls["n"] <= 2:
            raise RuntimeError("IO Error: Could not set lock on file: Conflicting lock is held in another process")
        return types.SimpleNamespace(close=lambda: calls.__setitem__("closed", True))
    sys.modules["duckdb"] = types.SimpleNamespace(connect=connect)
    try:
        with duckdb_opener("x.duckdb", retries=5, delay=0)() as c:
            assert c is not None
        assert calls["n"] == 3 and calls["closed"]                                                       # two lock errors, then success, then closed
        sys.modules["duckdb"] = types.SimpleNamespace(connect=lambda p, read_only=False: (_ for _ in ()).throw(RuntimeError("Parser Error: nonsense")))
        try:
            with duckdb_opener("x", retries=5, delay=0)():
                pass
            raise AssertionError("a non-lock error must surface immediately")
        except RuntimeError as e:
            assert "Parser Error" in str(e)
        sys.modules["duckdb"] = types.SimpleNamespace(connect=lambda p, read_only=False: (_ for _ in ()).throw(RuntimeError("Could not set lock on file")))
        try:
            with duckdb_opener("x", retries=3, delay=0)():
                pass
            raise AssertionError("should give up")
        except DatabaseLocked as e:
            assert "locked by another process" in str(e)
    finally:
        sys.modules.pop("duckdb", None)


def test_an_erased_subject_is_never_landed_again_by_the_loader():
    from sentinel.audit import subject_hash
    r = Rig(gateway=False)
    r.event("keep-1"); r.event("gone-1")
    r.drain()
    assert r.n("raw_events") == 2
    with sqlite3.connect(r.path, isolation_level=None) as c:                                                  # a data-subject erasure was approved
        c.execute("DELETE FROM raw_events WHERE user_id = 'gone-1'")
        c.execute("DELETE FROM kafka_log WHERE user_id = 'gone-1'")
        c.execute("INSERT INTO suppressed_subjects (subject_hash, suppressed_at, reason) VALUES (?, '2026-01-01 00:00:00', 'dsar')", (subject_hash("gone-1"),))
    r.event("gone-1"); r.event("keep-2")                                                                      # the source keeps sending the erased person
    e = r.broker.produce(MF, "x", dict(event_id=ids.new_event_id(), event_type="offer_viewed", ts=datetime.now(timezone.utc).isoformat(), user_id="gone-1", source="mobile_app"))
    res = r.drain()
    assert res["suppressed"] == 2 and res["events"] == 1                                                      # the event and the manifest row were skipped, the other customer landed
    assert sorted(x[0] for x in r.q("SELECT user_id FROM raw_events")) == ["keep-1", "keep-2"] and r.n("manifest") == 0
    assert r.loader.totals["suppressed"] == 2


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for n, f in tests:
        try:
            f(); print(f"PASS  {n}")
        except Exception as e:
            import traceback; failed += 1; print(f"FAIL  {n}: {type(e).__name__}: {e}"); traceback.print_exc()
    print(f"\n{len(tests) - failed}/{len(tests)} passed   (in-memory Kafka + SQLite; real Kafka and DuckDB not involved)")
    sys.exit(1 if failed else 0)

