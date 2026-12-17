#!/usr/bin/env python3
"""Run the sink loader: Kafka (native protocol, port 9092) -> DuckDB.

    pip install confluent-kafka duckdb
    python tools/run_sink.py                                   # runs until you press Ctrl+C
    python tools/run_sink.py --once                            # load what is in Kafka now, then stop

Reads local.env (KAFKA_BOOTSTRAP, KAFKA_API_KEY, KAFKA_API_SECRET, the topic names, ADMIN_TOKEN). Start the gateway with  --sink external
so that this process, not the gateway, lands the events.
"""
from __future__ import annotations

import os as _os

for _v in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    _os.environ.setdefault(_v, "1")

import argparse
import os
import socket
import sys
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


def main(argv=None) -> int:
    from sentinel.envfile import load_env_file
    load_env_file()
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.getenv("SENTINEL_DB") or str(ROOT / "data" / "sentinel.duckdb"))
    ap.add_argument("--gateway-url", default=os.getenv("SENTINEL_GATEWAY_URL", "http://127.0.0.1:8080"))
    ap.add_argument("--admin-token", default=os.getenv("ADMIN_TOKEN") or os.getenv("SENTINEL_ADMIN_TOKEN"))
    ap.add_argument("--group", default="sentinel-sink", help="Kafka consumer group (a new name re-reads the topic from the start)")
    ap.add_argument("--once", action="store_true", help="load what is there now, then exit")
    ap.add_argument("--no-gateway", action="store_true", help="do not contact the gateway (no demo faults, resets, re-consume or control logs)")
    a = ap.parse_args(argv)

    missing = [k for k in ("KAFKA_BOOTSTRAP", "KAFKA_API_KEY", "KAFKA_API_SECRET") if not os.getenv(k)]
    if missing:
        print("Set these first (they belong in local.env):", ", ".join(missing))
        print("KAFKA_BOOTSTRAP is the native address, e.g. pkc-xxxxx.us-east1.gcp.confluent.cloud:9092 (Cluster settings > Bootstrap server).")
        return 2
    for mod, pip in (("confluent_kafka", "confluent-kafka"), ("duckdb", "duckdb")):
        try:
            __import__(mod)
        except ImportError:
            print(f"The {pip} package is not installed. Run:  pip install {pip}")
            return 2

    host, _, port = os.environ["KAFKA_BOOTSTRAP"].rpartition(":")
    try:
        socket.create_connection((host, int(port or 9092)), timeout=8).close()
    except OSError as e:
        print(f"Cannot reach {os.environ['KAFKA_BOOTSTRAP']} ({e.__class__.__name__}).\n"
              "The loader must READ from Kafka, and Confluent Cloud offers no way to read over HTTPS, so it needs outbound port 9092.\n"
              "Run it from a network or machine that allows 9092 (a home connection or a cloud VM), or ask for the port to be opened.")
        return 1

    from sentinel.sink import ConfluentConsumer, HttpGateway, SinkLoader, duckdb_opener, ensure_schema
    ev, mf = os.getenv("KAFKA_EVENTS_TOPIC", "clickstream-ingestion"), os.getenv("KAFKA_MANIFEST_TOPIC", "clickstream-manifest")
    conf = {"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"], "security.protocol": "SASL_SSL", "sasl.mechanisms": "PLAIN",
            "sasl.username": os.environ["KAFKA_API_KEY"], "sasl.password": os.environ["KAFKA_API_SECRET"]}
    gateway = None if a.no_gateway else HttpGateway(a.gateway_url, a.admin_token)
    if gateway:
        try:
            gateway.stats()
        except Exception as e:
            print(f"note: the gateway at {a.gateway_url} is not reachable ({e.__class__.__name__}). Kafka will still be loaded, but demo faults, "
                  "resets, re-consume approvals and the attempts/consent logs will not sync until it is up and this loader is restarted.")
            gateway = None
    Path(a.db).parent.mkdir(parents=True, exist_ok=True)
    from sentinel import BUILD, __version__
    print(f"sentinel {__version__} ({BUILD})\nsink loader\n  Kafka     {os.environ['KAFKA_BOOTSTRAP']}  topics {ev}, {mf}  group {a.group}\n  DuckDB    {a.db}\n  gateway   {a.gateway_url if gateway else 'not used'}\n")
    consumer = ConfluentConsumer(conf, [ev, mf], a.group)
    loader = SinkLoader(consumer, duckdb_opener(a.db), ev, mf, gateway=gateway, init_schema=ensure_schema)
    stop = threading.Event()
    try:
        if a.once:
            idle = 0
            while idle < 2:
                r = loader.step(500, 3.0)
                idle = 0 if (r["messages"] or r["reset"] or r["reconsumed"]) else idle + 1
            t = loader.totals
            print(f"done: {t['events']} events, {t['manifest']} manifest rows, {t['dead']} undecodable, {t['dropped']} dropped by faults")
        else:
            print("running; press Ctrl+C to stop\n")
            loader.run(stop=stop)
    except KeyboardInterrupt:
        print("\nstopped")
    finally:
        consumer.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
