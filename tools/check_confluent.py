#!/usr/bin/env python3
"""Connectivity check for Confluent Cloud: can THIS machine log in, see the cluster, create topics, write a message and read it back?

    pip install confluent-kafka
    export KAFKA_BOOTSTRAP=pkc-xxxxx.us-east1.gcp.confluent.cloud:9092   # Cluster settings > Bootstrap server
    export KAFKA_API_KEY=...        # API keys: create a key scoped to THIS cluster
    export KAFKA_API_SECRET=...
    python tools/check_confluent.py --create-topics

The secret is read from the environment and is never printed. Exit code 0 = all checks passed.
"""
from __future__ import annotations

import argparse
import os
import secrets
import sys
import time
from datetime import datetime, timezone

ROOT = __import__("pathlib").Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from sentinel import ids  # noqa: E402

RESULTS = []


def check(name, ok, detail=""):
    RESULTS.append(ok)
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"   [{detail}]" if detail else ""), flush=True)
    return ok


def hint(err: str) -> str:
    e = err.lower()
    if "authenticat" in e or "sasl" in e:
        return "Login failed: check KAFKA_API_KEY and KAFKA_API_SECRET, that the key has not been deleted, and that it is a Kafka key (a Cloud resource-management key will not work for topics)."
    if "ssl" in e or "certificate" in e:
        return "TLS problem: a corporate proxy may be intercepting the connection."
    if "timed out" in e or "transport" in e or "resolve" in e or "broker" in e:
        return "Cannot reach the broker: check KAFKA_BOOTSTRAP (host:9092), your network or VPN, and that a firewall allows outbound port 9092."
    if "authoriz" in e or "acl" in e or "topic_authorization" in e:
        return "The key is valid but not allowed to use this topic: create the key with the right permissions."
    return "See the message above."


def main(argv=None) -> int:
    from sentinel.envfile import load_env_file
    load_env_file()
    ap = argparse.ArgumentParser()
    ap.add_argument("--create-topics", action="store_true", help="create the topics if they do not exist")
    ap.add_argument("--events-topic", default=os.getenv("KAFKA_EVENTS_TOPIC", "clickstream-ingestion"))
    ap.add_argument("--manifest-topic", default=os.getenv("KAFKA_MANIFEST_TOPIC", "clickstream-manifest"))
    ap.add_argument("--partitions", type=int, default=6)
    ap.add_argument("--rest", action="store_true", help="test the Kafka REST API over HTTPS port 443 instead of the native protocol on 9092")
    a = ap.parse_args(argv)
    if a.rest:
        return main_rest(a)

    missing = [k for k in ("KAFKA_BOOTSTRAP", "KAFKA_API_KEY", "KAFKA_API_SECRET") if not os.getenv(k)]
    if missing:
        print("Set these environment variables first:", ", ".join(missing))
        return 2
    try:
        from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
        from confluent_kafka.admin import AdminClient, NewTopic
    except ImportError:
        print("The confluent-kafka package is not installed. Run: pip install confluent-kafka")
        return 2

    conf = {"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "security.protocol": "SASL_SSL", "sasl.mechanisms": "PLAIN",
            "sasl.username": os.environ["KAFKA_API_KEY"], "sasl.password": os.environ["KAFKA_API_SECRET"], "socket.timeout.ms": 15000}
    print(f"\nChecking {conf['bootstrap.servers']} as API key {conf['sasl.username'][:4]}...\n")

    print("1. Reach and log in to the cluster")
    admin = AdminClient(conf)
    try:
        md = admin.list_topics(timeout=20)
    except Exception as e:
        check("connect and authenticate", False, str(e)[:160])
        print("\n  Hint:", hint(str(e)))
        return 1
    check("connect and authenticate", True, f"cluster {md.cluster_id}, {len(md.brokers)} broker address(es)")
    existing = set(md.topics)

    print("2. Topics")
    wanted = [a.events_topic, a.manifest_topic]
    if a.create_topics:
        todo = [NewTopic(t, num_partitions=a.partitions if t == a.events_topic else max(1, a.partitions // 2), replication_factor=3) for t in wanted if t not in existing]
        for t, fut in (admin.create_topics(todo) if todo else {}).items():
            try:
                fut.result()
            except KafkaException as e:
                if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    check(f"create topic {t}", False, str(e)[:160])
                    print("\n  Hint:", hint(str(e)))
                    return 1
        time.sleep(2)
        existing = set(admin.list_topics(timeout=20).topics)
    for t in wanted:
        check(f"topic {t} exists", t in existing, "" if t in existing else "re-run with --create-topics, or create it in the Confluent console")
    if not all(t in existing for t in wanted):
        return 1

    print("3. Write a message and read it back")
    eid = ids.new_event_id(datetime.now(timezone.utc))
    value = f'{{"event_id":"{eid}","check":"sentinel-connectivity"}}'.encode()
    got = {}

    def cb(err, msg):
        got["err"], got["p"], got["o"] = err, msg.partition(), msg.offset()

    prod = Producer({**conf, "enable.idempotence": True})
    prod.produce(a.events_topic, key=eid, value=value, on_delivery=cb)
    left = prod.flush(30)
    if not check("produce one event (16-digit id) and get a delivery report", left == 0 and got.get("err") is None and "o" in got,
                 f"partition {got.get('p')} offset {got.get('o')}" if "o" in got else f"error: {got.get('err')}"):
        print("\n  Hint:", hint(str(got.get("err"))))
        return 1
    cons = Consumer({**conf, "group.id": "sentinel-check-" + secrets.token_hex(4), "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    try:
        cons.assign([TopicPartition(a.events_topic, got["p"], got["o"])])
        msg, deadline = None, time.time() + 20
        while time.time() < deadline and msg is None:
            m = cons.poll(1.0)
            if m is not None and not m.error():
                msg = m
        check("read the same message back by partition and offset", msg is not None and msg.value() == value and msg.key().decode() == eid)
        low, high = cons.get_watermark_offsets(TopicPartition(a.events_topic, got["p"]), timeout=15)
        check("offset watermarks are readable (needed to prove loss)", high >= got["o"] + 1, f"low {low}, high {high}")
    finally:
        cons.close()
    prod.produce(a.manifest_topic, key=eid, value=b'{"check":"manifest"}')
    check("write to the manifest topic", prod.flush(30) == 0)

    ok = all(RESULTS)
    print(f"\n{sum(RESULTS)} of {len(RESULTS)} checks passed. " + ("Connectivity is fine: the Kafka adapters can be built on this." if ok else "Fix the failures above first."))
    return 0 if ok else 1


def main_rest(a) -> int:
    """REST mode: HTTPS on 443 only. Standard library, no confluent-kafka needed."""
    from sentinel.kafka_rest import HINTS, KafkaRest, RestError
    missing = [k for k in ("KAFKA_REST_ENDPOINT", "KAFKA_CLUSTER_ID", "KAFKA_API_KEY", "KAFKA_API_SECRET") if not os.getenv(k)]
    if missing:
        print("Set these environment variables first:", ", ".join(missing))
        print("  KAFKA_REST_ENDPOINT  Cluster settings > REST endpoint, e.g. https://pkc-xxxxx.us-east1.gcp.confluent.cloud:443")
        print("  KAFKA_CLUSTER_ID     the lkc-... id shown on the cluster overview")
        return 2
    k = KafkaRest(os.environ["KAFKA_REST_ENDPOINT"], os.environ["KAFKA_CLUSTER_ID"], os.environ["KAFKA_API_KEY"], os.environ["KAFKA_API_SECRET"])
    print(f"\nChecking the REST API at {os.environ['KAFKA_REST_ENDPOINT']} (cluster {os.environ['KAFKA_CLUSTER_ID']}) as API key {os.environ['KAFKA_API_KEY'][:4]}...\n")

    def fail(name, e):
        check(name, False, str(e)[:170])
        print("\n  Hint:", HINTS.get(getattr(e, "status", None), "Cannot reach the endpoint: check the URL, your network or VPN, and that outbound HTTPS is allowed."))
        return 1

    print("1. Reach and log in over HTTPS")
    try:
        existing = {t["topic_name"] for t in k.list_topics()}
    except RestError as e:
        return fail("list topics (reach + log in)", e)
    check("list topics (reach + log in)", True, f"{len(existing)} topic(s) visible")
    print("2. Topics")
    wanted = [a.events_topic, a.manifest_topic]
    if a.create_topics:
        for t in wanted:
            if t not in existing:
                try:
                    k.create_topic(t, a.partitions if t == a.events_topic else max(1, a.partitions // 2))
                except RestError as e:
                    return fail(f"create topic {t}", e)
        time.sleep(2)
        existing = {t["topic_name"] for t in k.list_topics()}
    for t in wanted:
        check(f"topic {t} exists", t in existing, "" if t in existing else "re-run with --create-topics")
    if not all(t in existing for t in wanted):
        return 1
    print("3. Produce, and get the partition and offset back")
    eid = ids.new_event_id(datetime.now(timezone.utc))
    try:
        r1 = k.produce(a.events_topic, eid, {"event_id": eid, "check": "sentinel-rest"})
        r2 = k.produce(a.events_topic, eid, {"event_id": eid, "check": "sentinel-rest-2"})
    except RestError as e:
        return fail("produce an event with a 16-digit key", e)
    check("produce an event with a 16-digit key; the delivery report carries partition and offset", True, f"partition {r1['partition']} offset {r1['offset']}")
    check("the same key goes to the same partition and the offset advances", r2["partition"] == r1["partition"] and r2["offset"] > r1["offset"], f"next offset {r2['offset']}")
    try:
        k.produce(a.manifest_topic, eid, {"check": "manifest"})
        check("write to the manifest topic", True)
    except RestError as e:
        return fail("write to the manifest topic", e)
    print("4. The native protocol (needed by the sink loader, which must READ messages)")
    import socket
    from urllib.parse import urlparse
    host = (os.getenv("KAFKA_BOOTSTRAP") or urlparse(os.environ["KAFKA_REST_ENDPOINT"]).hostname + ":9092").rsplit(":", 1)[0]
    try:
        socket.create_connection((host, 9092), timeout=6).close()
        print(f"  info  {host}:9092 is reachable from here, so a native consumer (the sink loader) can run on this machine")
    except OSError as e:
        print(f"  WARN  {host}:9092 is NOT reachable from here ({e.__class__.__name__}). REST over 443 works for producing, but the sink loader needs port 9092:")
        print("        run the loader on a machine or network that allows it, or ask for 9092 to be opened.")
    ok = all(RESULTS)
    print(f"\n{sum(RESULTS)} of {len(RESULTS)} checks passed. " + ("REST produce works: the gateway can write to Kafka over port 443." if ok else "Fix the failures above first."))
    print("Note: reading a message back is not covered by the REST API, so use the native mode (without --rest) to test the consumer path.")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
