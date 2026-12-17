"""Tests the connectivity checker's logic against a STUB of the confluent_kafka library (not against Confluent itself)."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"          # tests must not read a real local.env

import io
import os
import sys
import types
from contextlib import redirect_stdout
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools"))
sys.path.insert(0, str(ROOT))
SECRET = "SUPER-SECRET-VALUE-123"


def install_stub(mode="ok"):
    ck, adm = types.ModuleType("confluent_kafka"), types.ModuleType("confluent_kafka.admin")
    log = []

    class KafkaError:
        TOPIC_ALREADY_EXISTS = 36
        def __init__(s, code): s._c = code
        def code(s): return s._c

    class KafkaException(Exception): pass

    class Msg:
        def __init__(s, k, v, p, o): s._k, s._v, s._p, s._o = k, v, p, o
        def partition(s): return s._p
        def offset(s): return s._o
        def error(s): return None
        def key(s): return s._k.encode() if isinstance(s._k, str) else s._k
        def value(s): return s._v

    store = {}
    topics = {"clickstream-ingestion": 6, "clickstream-manifest": 3} if mode != "no_topics" else {}

    class AdminClient:
        def __init__(s, conf): s.conf = conf
        def list_topics(s, timeout=None):
            if mode == "auth": raise KafkaException("SASL authentication failed: invalid credentials")
            if mode == "network": raise KafkaException("Failed to resolve broker: timed out")
            return types.SimpleNamespace(cluster_id="lkc-stub", brokers={1: 1, 2: 2}, topics={t: object() for t in topics})
        def create_topics(s, new):
            log.append(("create", [n.topic for n in new]))
            for n in new: topics[n.topic] = n.num_partitions
            f = types.SimpleNamespace(result=lambda: None)
            return {n.topic: f for n in new}

    class NewTopic:
        def __init__(s, topic, num_partitions=1, replication_factor=1): s.topic, s.num_partitions = topic, num_partitions

    class TopicPartition:
        def __init__(s, topic, partition=-1, offset=-1): s.topic, s.partition, s.offset = topic, partition, offset

    class Producer:
        def __init__(s, conf): log.append(("producer", conf.get("enable.idempotence")))
        def produce(s, topic, key=None, value=None, on_delivery=None):
            p, o = 2, len(store.setdefault(topic, []))
            store[topic].append(Msg(key, value, p, o))
            if on_delivery: on_delivery(None if mode != "produce_fail" else "TOPIC_AUTHORIZATION_FAILED", Msg(key, value, p, o))
        def flush(s, timeout=None): return 0

    class Consumer:
        def __init__(s, conf): s.pos = None
        def assign(s, tps): s.tp = tps[0]
        def poll(s, t): return store[s.tp.topic][s.tp.offset]
        def get_watermark_offsets(s, tp, timeout=None): return 0, len(store[tp.topic])
        def close(s): pass

    ck.KafkaError, ck.KafkaException, ck.Producer, ck.Consumer, ck.TopicPartition = KafkaError, KafkaException, Producer, Consumer, TopicPartition
    adm.AdminClient, adm.NewTopic = AdminClient, NewTopic
    sys.modules["confluent_kafka"], sys.modules["confluent_kafka.admin"] = ck, adm
    return log


def run(mode="ok", args=(), env=True):
    log = install_stub(mode)
    for k in ("KAFKA_BOOTSTRAP", "KAFKA_API_KEY", "KAFKA_API_SECRET"):
        os.environ.pop(k, None)
    if env:
        os.environ.update(KAFKA_BOOTSTRAP="pkc-test.us-east1.gcp.confluent.cloud:9092", KAFKA_API_KEY="ABCD1234KEY", KAFKA_API_SECRET=SECRET)
    sys.modules.pop("check_confluent", None)
    import check_confluent
    buf = io.StringIO()
    with redirect_stdout(buf):
        code = check_confluent.main(list(args))
    return code, buf.getvalue(), log


def test_all_checks_pass_and_the_secret_is_never_printed():
    code, out, log = run("ok")
    assert code == 0 and "FAIL" not in out and "7 of 7 checks passed" in out, out
    assert SECRET not in out and "ABCD1234KEY" not in out.replace("ABCD...", "")        # only the first 4 characters of the key are shown
    assert ("producer", True) in log                                                      # idempotent producer


def test_creates_missing_topics_only_when_asked():
    code, out, log = run("no_topics")
    assert code == 1 and "re-run with --create-topics" in out and not any(l[0] == "create" for l in log)
    code, out, log = run("no_topics", ["--create-topics"])
    assert code == 0 and ("create", ["clickstream-ingestion", "clickstream-manifest"]) in log


def test_failures_explain_what_to_fix():
    code, out, _ = run("auth")
    assert code == 1 and "FAIL  connect and authenticate" in out and "Kafka key" in out and SECRET not in out
    code, out, _ = run("network")
    assert code == 1 and "9092" in out and "firewall" in out
    code, out, _ = run("produce_fail")
    assert code == 1 and "FAIL  produce one event" in out


def test_missing_environment_is_reported_before_anything_runs():
    code, out, _ = run("ok", env=False)
    assert code == 2 and "KAFKA_BOOTSTRAP" in out and "KAFKA_API_SECRET" in out


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for n, f in tests:
        try:
            f(); print(f"PASS  {n}")
        except Exception as e:
            import traceback; failed += 1; print(f"FAIL  {n}: {type(e).__name__}: {e}"); traceback.print_exc()
    print(f"\n{len(tests) - failed}/{len(tests)} passed   (against a stub of the library, not Confluent)")
    sys.exit(1 if failed else 0)
