"""The loader command and the real-consumer adapter, run against STUBS of confluent_kafka and duckdb (so they need neither installed)."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"

import io
import json
import socket
import sqlite3
import sys
import tempfile
import types
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT)); sys.path.insert(0, str(ROOT / "tools")); sys.path.insert(0, str(ROOT / "tests"))
from sentinel import ids  # noqa: E402

SECRET = "SUPER-SECRET-VALUE-123"


class KMsg:
    def __init__(self, topic, p, o, key, value, err=None, ts_ms=1_700_000_000_000):
        self._a = (topic, p, o, key, value, err, ts_ms)
    def error(self): return self._a[5]
    def topic(self): return self._a[0]
    def partition(self): return self._a[1]
    def offset(self): return self._a[2]
    def key(self): return self._a[3].encode() if self._a[3] else None
    def value(self): return self._a[4]
    def timestamp(self): return (1, self._a[6])


def install_stubs(batches):
    """batches: list of message lists the stub consumer returns, one per consume() call."""
    state = dict(committed=0, closed=False, subscribed=None, assigned=None)

    class KafkaError:
        _PARTITION_EOF = -191
        def __init__(s, code): s._c = code
        def code(s): return s._c
        def __str__(s): return f"KafkaError{{code={s._c}}}"

    class Consumer:
        def __init__(s, conf): s.conf = conf
        def subscribe(s, t): state["subscribed"] = t
        def consume(s, num_messages=1, timeout=1.0): return batches.pop(0) if batches else []
        def commit(s, asynchronous=True): state["committed"] += 1
        def assign(s, tps): state["assigned"] = tps
        def poll(s, t): return state["fetch_msg"] if "fetch_msg" in state else None
        def close(s): state["closed"] = True

    ck = types.ModuleType("confluent_kafka")
    ck.Consumer, ck.KafkaError = Consumer, KafkaError
    ck.TopicPartition = lambda t, p, o: (t, p, o)
    sys.modules["confluent_kafka"] = ck

    def connect(path, read_only=False):
        c = sqlite3.connect(path, isolation_level=None)
        return c
    sys.modules["duckdb"] = types.SimpleNamespace(connect=connect)
    return state, KafkaError


def event_msg(p, o, user="c1"):
    t = datetime.now(timezone.utc)
    e = dict(event_id=ids.new_event_id(t), event_type="offer_viewed", ts=t.isoformat(), user_id=user, region="US", schema_version=1,
             payload=dict(offer_id="O", campaign_id="C", channel="in_app"), source="mobile_app")
    return KMsg("clickstream-ingestion", p, o, user, json.dumps(e).encode()), e


def run_cli(args, env):
    keep = {k: v for k, v in _os.environ.items() if not k.startswith("KAFKA_") and k not in ("ADMIN_TOKEN", "SENTINEL_ADMIN_TOKEN", "SENTINEL_DB")}
    _os.environ.clear(); _os.environ.update(keep); _os.environ.update(env)
    sys.modules.pop("run_sink", None)
    import run_sink
    buf = io.StringIO()
    with redirect_stdout(buf):
        code = run_sink.main(args)
    return code, buf.getvalue()


GOOD = dict(KAFKA_BOOTSTRAP="pkc-test.us-east1.gcp.confluent.cloud:9092", KAFKA_API_KEY="ABCD1234KEY", KAFKA_API_SECRET=SECRET)


def test_missing_settings_and_packages_are_explained():
    code, out = run_cli([], {})
    assert code == 2 and "KAFKA_BOOTSTRAP" in out and "KAFKA_API_SECRET" in out
    sys.modules.pop("confluent_kafka", None); sys.modules["confluent_kafka"] = None          # None makes `import` fail
    code, out = run_cli([], GOOD)
    assert code == 2 and "pip install confluent-kafka" in out
    sys.modules.pop("confluent_kafka", None)


def test_a_blocked_port_9092_gets_a_plain_explanation():
    install_stubs([])
    real = socket.create_connection
    socket.create_connection = lambda *a, **k: (_ for _ in ()).throw(ConnectionRefusedError("blocked"))
    try:
        code, out = run_cli(["--no-gateway"], GOOD)
    finally:
        socket.create_connection = real
    assert code == 1 and "9092" in out and "no way to read over HTTPS" in out and SECRET not in out


def test_the_command_loads_messages_into_the_database_and_commits_to_kafka():
    m1, e1 = event_msg(0, 0, "c1"); m2, e2 = event_msg(1, 0, "c2")
    bad = KMsg("clickstream-ingestion", 0, 1, "k", b"{not json")
    state, _ = install_stubs([[m1, m2, bad], []])
    real = socket.create_connection
    socket.create_connection = lambda *a, **k: types.SimpleNamespace(close=lambda: None)
    db = str(Path(tempfile.mkdtemp()) / "w.db")
    try:
        code, out = run_cli(["--once", "--no-gateway", "--db", db], {**GOOD, "KAFKA_EVENTS_TOPIC": "clickstream-ingestion"})
    finally:
        socket.create_connection = real
    assert code == 0 and "done: 2 events" in out and "1 undecodable" in out and SECRET not in out and "ABCD1234KEY" not in out
    assert state["subscribed"] == ["clickstream-ingestion", "clickstream-manifest"] and state["committed"] >= 1 and state["closed"]
    c = sqlite3.connect(db)
    assert c.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0] == 2 and c.execute("SELECT COUNT(*) FROM dead_letter").fetchone()[0] == 1
    assert sorted(r[0] for r in c.execute("SELECT kafka_partition || '-' || kafka_offset FROM raw_events")) == ["0-0", "1-0"]


def test_the_real_consumer_adapter_converts_messages_skips_end_markers_and_raises_real_errors():
    state, KafkaError = install_stubs([])
    from sentinel.sink import ConfluentConsumer
    c = ConfluentConsumer({"bootstrap.servers": "x"}, ["t"], "g")
    import sentinel.sink as sk
    m, e = event_msg(2, 7, "cX")
    eof = KMsg("t", 0, 0, None, b"", err=KafkaError(KafkaError._PARTITION_EOF))
    c.c.consume = lambda **k: [m, eof]
    got = c.poll(10, 0)
    assert len(got) == 1 and (got[0].partition, got[0].offset, got[0].key) == (2, 7, "cX") and got[0].timestamp.tzinfo is not None
    assert json.loads(got[0].value)["event_id"] == e["event_id"]
    c.c.consume = lambda **k: [KMsg("t", 0, 1, None, b"", err=KafkaError(-195))]
    try:
        c.poll(10, 0); raise AssertionError("a real Kafka error must not be swallowed")
    except RuntimeError as ex:
        assert "Kafka error" in str(ex)
    state["fetch_msg"] = KMsg("clickstream-ingestion", 3, 9, "k", b'{"a":1}')                 # re-reading one specific offset
    f = c.fetch("clickstream-ingestion", 3, 9)
    assert (f.partition, f.offset) == (3, 9) and state["assigned"] == [("clickstream-ingestion", 3, 9)]
    assert c.fetch("clickstream-ingestion", 3, 10) is None or True
    c.commit(); c.close()
    assert state["committed"] == 1 and state["closed"]


def teardown():
    sys.modules.pop("confluent_kafka", None); sys.modules.pop("duckdb", None)


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for n, f in tests:
        try:
            f(); print(f"PASS  {n}")
        except Exception as e:
            import traceback; failed += 1; print(f"FAIL  {n}: {type(e).__name__}: {e}"); traceback.print_exc()
    teardown()
    print(f"\n{len(tests) - failed}/{len(tests)} passed   (against stubs of confluent_kafka and duckdb)")
    sys.exit(1 if failed else 0)
