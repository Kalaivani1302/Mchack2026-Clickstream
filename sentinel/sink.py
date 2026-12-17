"""The sink loader: Kafka -> DuckDB.

Reads the events and manifest topics, lands each message in DuckDB with its partition and offset, and keeps the gateway's control
logs (attempts, consent) in step. Design rules:
  * at-least-once + idempotent: the database write happens first, the Kafka offset commit second, and every insert is keyed on
    (topic, partition, offset), so a crash or a re-read never creates a duplicate;
  * a message that cannot be decoded goes to dead_letter instead of stopping the loader;
  * the database is opened only for the length of one batch (DuckDB allows one writer), so the control tower can read between batches;
  * demo faults (drop, duplicate, delay) and the "re-consume" approval are driven from the gateway, so the phone's Lab controls still work.
Consumer implementations: ConfluentConsumer (the real one, needs confluent-kafka and port 9092) and MemoryBroker/MemoryConsumer (tests).
"""
from __future__ import annotations

import json
import random
import threading
import time
import urllib.request
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import ids as _ids
from .audit import subject_hash
from .sqlutil import StepError, bi, js, now_ts, run_script, ts

ROOT = Path(__file__).resolve().parent.parent


@dataclass
class Msg:
    topic: str
    partition: int
    offset: int
    key: str | None
    value: bytes
    timestamp: datetime | None = None


# --------------------------------------------------------------------------------------- in-memory Kafka (tests and demos without a cluster)
class MemoryBroker:
    """Stands in for Kafka. `produce` has the same shape as KafkaRest.produce, so the gateway can write to it directly."""

    def __init__(self, partitions: int = 6):
        self.partitions, self.log, self.committed, self.lock = partitions, {}, {}, threading.Lock()
        self.clock = lambda: datetime.now(timezone.utc)                         # tests can fake the broker's time

    def produce(self, topic: str, key: str, value, partition: int | None = None) -> dict:
        data = bytes(value) if isinstance(value, (bytes, bytearray)) else json.dumps(value).encode()
        with self.lock:
            p = partition if partition is not None else sum(map(ord, key)) % self.partitions
            part = self.log.setdefault(topic, {}).setdefault(p, [])
            now = self.clock()
            part.append(Msg(topic, p, len(part), key, data, now))
            return dict(partition=p, offset=len(part) - 1, timestamp=now.isoformat())

    def consumer(self, group: str, topics: list[str]) -> "MemoryConsumer":
        return MemoryConsumer(self, group, topics)


class MemoryConsumer:
    def __init__(self, broker: MemoryBroker, group: str, topics: list[str]):
        self.b, self.group, self.topics, self.pos = broker, group, topics, {}

    def _start(self, topic, p):
        return self.pos.get((topic, p), self.b.committed.get((self.group, topic, p), 0))

    def poll(self, max_messages: int = 200, timeout_s: float = 0.0) -> list[Msg]:
        out = []
        with self.b.lock:
            for t in self.topics:
                for p in sorted(self.b.log.get(t, {})):
                    part, start = self.b.log[t][p], self._start(t, p)
                    take = part[start:start + max(0, max_messages - len(out))]
                    if take:
                        self.pos[(t, p)] = start + len(take)
                        out += take
        return out

    def commit(self):
        for (t, p), off in self.pos.items():
            self.b.committed[(self.group, t, p)] = off

    def fetch(self, topic: str, partition: int, offset: int):
        with self.b.lock:
            part = self.b.log.get(topic, {}).get(partition, [])
            return part[offset] if 0 <= offset < len(part) else None

    def close(self):
        pass


# --------------------------------------------------------------------------------------- the real consumer (native protocol, port 9092)
class ConfluentConsumer:
    """NOT exercised by the automated tests (it needs a cluster and the confluent-kafka package). Keep it small."""

    def __init__(self, conf: dict, topics: list[str], group: str):
        from confluent_kafka import Consumer
        self.conf, self.topics = dict(conf), topics
        self.c = Consumer({**self.conf, "group.id": group, "enable.auto.commit": False, "auto.offset.reset": "earliest"})
        self.c.subscribe(topics)

    def poll(self, max_messages: int = 200, timeout_s: float = 1.0) -> list[Msg]:
        from confluent_kafka import KafkaError
        out = []
        for m in self.c.consume(num_messages=max_messages, timeout=timeout_s):
            if m.error():
                if m.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(f"Kafka error: {m.error()}")
            kind, ms = m.timestamp()
            out.append(Msg(m.topic(), m.partition(), m.offset(), m.key().decode() if m.key() else None, m.value() or b"",
                           datetime.fromtimestamp(ms / 1000, timezone.utc) if kind != 0 and ms > 0 else None))
        return out

    def commit(self):
        self.c.commit(asynchronous=False)

    def fetch(self, topic: str, partition: int, offset: int):
        """Read one specific message again (used to re-consume offsets the warehouse never received)."""
        import secrets
        from confluent_kafka import Consumer, TopicPartition
        c = Consumer({**self.conf, "group.id": "sentinel-fetch-" + secrets.token_hex(4), "enable.auto.commit": False})
        try:
            c.assign([TopicPartition(topic, partition, offset)])
            deadline = time.time() + 15
            while time.time() < deadline:
                m = c.poll(1.0)
                if m is not None and not m.error() and m.offset() == offset:
                    kind, ms = m.timestamp()
                    return Msg(topic, partition, offset, m.key().decode() if m.key() else None, m.value() or b"",
                               datetime.fromtimestamp(ms / 1000, timezone.utc) if kind != 0 and ms > 0 else None)
        finally:
            c.close()
        return None

    def close(self):
        self.c.close()


# --------------------------------------------------------------------------------------- how the loader talks to the gateway
class LocalGateway:
    """In-process (tests): wraps a Gateway object."""
    def __init__(self, gw): self.gw = gw
    def stats(self): return self.gw.stats()
    def export(self, name): return self.gw.export(name)


class HttpGateway:
    def __init__(self, base: str, token: str | None = None, timeout: float = 10.0):
        self.base, self.token, self.timeout = base.rstrip("/"), token, timeout

    def _get(self, path):
        req = urllib.request.Request(self.base + path, headers={"X-Admin-Token": self.token} if self.token else {})
        with urllib.request.urlopen(req, timeout=self.timeout) as r:
            return r.read()

    def stats(self): return json.loads(self._get("/v1/stats"))
    def export(self, name): return self._get(f"/admin/export?name={name}")


# --------------------------------------------------------------------------------------- database access
class DatabaseLocked(Exception):
    pass


def duckdb_opener(path, read_only: bool = False, retries: int = 60, delay: float = 0.25):
    """Returns a context manager that opens DuckDB, waiting politely while another process holds the file (DuckDB allows one writer)."""
    @contextmanager
    def open_():
        import duckdb
        conn, last = None, None
        for _ in range(retries):
            try:
                conn = duckdb.connect(str(path), read_only=read_only)
                break
            except Exception as e:
                if any(w in str(e).lower() for w in ("lock", "conflicting", "being used by another process")):
                    last = e
                    time.sleep(delay)
                    continue
                raise
        if conn is None:
            raise DatabaseLocked(f"{path} stayed locked by another process for {retries * delay:.0f}s: {last}")
        try:
            yield conn
        finally:
            conn.close()
    return open_


def ensure_schema(conn, translate=None):
    run_script(conn, (ROOT / "sql" / "schema.sql").read_text())
    run_script(conn, (ROOT / "sql" / "views_duckdb.sql").read_text(), translate)


@contextmanager
def transaction(conn):
    conn.execute("BEGIN")
    try:
        yield
        conn.execute("COMMIT")
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except Exception:
            pass
        raise


# --------------------------------------------------------------------------------------- the loader
RAW = ("INSERT OR IGNORE INTO raw_events (landing_id, kafka_topic, kafka_partition, kafka_offset, event_id, source, event_type, channel, event_ts, "
       "user_id, region, schema_version, payload, landed_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)")
KLOG = ("INSERT OR IGNORE INTO kafka_log (kafka_topic, kafka_partition, kafka_offset, event_id, event_type, source, user_id, kafka_ts) "
        "VALUES (?,?,?,?,?,?,?,?)")
MAN = ("INSERT OR IGNORE INTO manifest (event_id, source, event_type, event_ts, user_id, region, amount, currency, order_id, offer_id, campaign_id, "
       "channel, message_id) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)")
DLQ = "INSERT OR IGNORE INTO dead_letter (kafka_topic, kafka_partition, kafka_offset, raw_value, error, received_at) VALUES (?,?,?,?,?,?)"
CLEAR = ("raw_events", "kafka_log", "manifest", "gateway_attempts", "consent_log", "bronze_events", "quarantine", "dead_letter", "loader_state")


class SinkLoader:
    def __init__(self, consumer, db_open, events_topic: str, manifest_topic: str | None, gateway=None, seed: int = 7, say=print, init_schema=None):
        self.consumer, self.db_open, self.gateway, self.say = consumer, db_open, gateway, say
        self.events_topic, self.manifest_topic = events_topic, manifest_topic
        self.rng = random.Random(seed)
        self._seen, self._epoch, self._skip, self.faults, self._ready, self._init = None, None, {}, {}, False, init_schema
        self._suppressed: set = set()
        self.totals = dict(events=0, manifest=0, dead=0, dropped=0, duplicated=0, reconsumed=0, suppressed=0)

    # ---- one pass of the loop -------------------------------------------------------------------------------------------------
    def step(self, max_messages: int = 200, timeout_s: float = 1.0) -> dict:
        res = dict(events=0, manifest=0, dead=0, dropped=0, duplicated=0, skipped_old=0, suppressed=0, reset=False, reconsumed=0)
        st = self._control()
        if st is not None:
            self._sync_if_needed(st, res)
        msgs = self.consumer.poll(max_messages, timeout_s)
        if msgs:
            with self.db_open() as conn:
                self._prepare(conn)
                self._suppressed = self._load_suppressed(conn)
                with transaction(conn):
                    for m in msgs:
                        self._route(conn, m, res)
            self.consumer.commit()                      # only after the rows are safely in the database
        for k in ("events", "manifest", "dead", "dropped", "duplicated", "reconsumed", "suppressed"):
            self.totals[k] += res[k]
        res["messages"] = len(msgs)
        return res

    def run(self, poll_interval: float = 0.5, stop: threading.Event | None = None, idle_report_s: float = 15.0):
        stop, last = stop or threading.Event(), time.time()
        while not stop.is_set():
            try:
                r = self.step()
            except DatabaseLocked as e:
                self.say(f"waiting: {e}")
                time.sleep(1)
                continue
            if r["messages"] or r["reset"] or r["reconsumed"]:
                self.say(f"loaded {r['events']} events, {r['manifest']} manifest rows"
                         + (f", {r['dropped']} dropped by the demo fault" if r["dropped"] else "") + (f", {r['duplicated']} duplicated" if r["duplicated"] else "")
                         + (f", {r['dead']} undecodable" if r["dead"] else "") + (f", {r['reconsumed']} re-consumed" if r["reconsumed"] else "")
                         + (" (data reset)" if r["reset"] else ""))
                last = time.time()
            else:
                if time.time() - last > idle_report_s:
                    self.say(f"idle; so far {self.totals['events']} events, {self.totals['manifest']} manifest rows")
                    last = time.time()
                time.sleep(poll_interval)

    # ---- control plane ---------------------------------------------------------------------------------------------------------
    def _prepare(self, conn):
        if not self._ready:
            if self._init:
                self._init(conn)
            self._ready = True

    def _control(self):
        if self.gateway is None:
            return None
        try:
            st = self.gateway.stats()
        except Exception:
            return None                                  # gateway unreachable: keep loading Kafka, skip control and log sync
        k = st.get("kafka", {})
        self.faults = st.get("faults", {})
        self._epoch = _parse_iso(k.get("epoch"))
        self._skip = k.get("skip_below") or {}
        gens = (k.get("reset_generation"), k.get("reconsume_generation"))
        if self._seen is None:
            self._seen = gens
        return st

    def _sync_if_needed(self, st, res):
        k = st.get("kafka", {})
        gens = (k.get("reset_generation"), k.get("reconsume_generation"))
        if gens[0] != self._seen[0]:
            self._reset()
            res["reset"] = True
        if gens[1] != self._seen[1]:
            res["reconsumed"] = self._reconsume()
        self._seen = gens
        rows = st.get("stage_rows", {})
        with self.db_open() as conn:
            self._prepare(conn)
            for name in ("attempts", "consent"):
                if rows.get(name, 0) != self._state_peek(conn, name):
                    self._sync_log(conn, name)

    @staticmethod
    def _load_suppressed(conn) -> set:
        try:
            return {r[0] for r in conn.execute("SELECT subject_hash FROM suppressed_subjects").fetchall()}
        except Exception:
            return set()

    def _state_peek(self, conn, name):
        r = conn.execute("SELECT value FROM loader_state WHERE name = ?", (name,)).fetchone()
        return r[0] if r else 0

    def _sync_log(self, conn, name):
        done = self._state_peek(conn, name)
        lines = [l for l in self.gateway.export(name).splitlines() if l.strip()]
        if len(lines) < done:                            # the gateway was reset behind our back
            with transaction(conn):
                for t in CLEAR:
                    conn.execute(f"DELETE FROM {t}")
            done = 0
        rows, n = [], done
        for line in lines[done:]:
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                break                                    # a half-written last line: pick it up next time
            n += 1
        with transaction(conn):
            for r in rows:
                if name == "attempts":
                    conn.execute("INSERT INTO gateway_attempts (request_id, event_id, event_type, source, status, note, attempt_ts) VALUES (?,?,?,?,?,?,?)",
                                 (r.get("request_id"), bi(r.get("event_id")), r.get("event_type"), r.get("source"), r["status"], r.get("note"), ts(r["ts_attempt"])))
                elif subject_hash(r["user_id"]) in self._load_suppressed(conn):
                    continue
                else:
                    conn.execute("INSERT OR IGNORE INTO consent_log (user_id, region, purpose, status, effective_at, recorded_at) VALUES (?,?,?,?,?,?)",
                                 (r["user_id"], r.get("region"), r["purpose"], r["status"], ts(r["effective_at"]), now_ts()))
            conn.execute("INSERT OR REPLACE INTO loader_state (name, value) VALUES (?, ?)", (name, n))

    def _reset(self):
        with self.db_open() as conn:
            self._prepare(conn)
            with transaction(conn):
                for t in CLEAR:
                    conn.execute(f"DELETE FROM {t}")
        self.say("data reset requested by the gateway: tables cleared; older Kafka messages will be ignored")

    def _reconsume(self) -> int:
        """Re-read from Kafka the offsets that were consumed but never reached raw_events, and land them (no faults)."""
        recovered = 0
        with self.db_open() as conn:
            self._prepare(conn)
            todo = conn.execute(
                "SELECT k.kafka_topic, k.kafka_partition, k.kafka_offset FROM kafka_log k LEFT JOIN raw_events r "
                "ON r.kafka_topic = k.kafka_topic AND r.kafka_partition = k.kafka_partition AND r.kafka_offset = k.kafka_offset "
                "WHERE r.landing_id IS NULL AND k.kafka_topic = ?", (self.events_topic,)).fetchall()
            with transaction(conn):
                for topic, part, off in todo:
                    m = self.consumer.fetch(topic, part, off)
                    if m is None:
                        self.say(f"cannot re-read {topic}[{part}]@{off}: no longer in Kafka (retention?)")
                        continue
                    if self._land(conn, m, faults=False) is not None:
                        recovered += 1
        self.say(f"re-consume: {recovered} of {len(todo)} missing offsets landed")
        return recovered

    # ---- messages --------------------------------------------------------------------------------------------------------------
    def _route(self, conn, m: Msg, res):
        old_by_offset = m.offset < int(self._skip.get(m.topic, {}).get(str(m.partition), 0))        # exact: below the boundary published at the reset
        old_by_time = self._epoch is not None and m.timestamp is not None and m.timestamp < self._epoch - timedelta(seconds=5)   # fallback after restarts
        if old_by_offset or old_by_time:
            res["skipped_old"] += 1                      # written before the last reset
            return
        if m.topic == self.events_topic:
            self._event(conn, m, res)
        elif m.topic == self.manifest_topic:
            self._manifest(conn, m, res)

    def _decode(self, conn, m: Msg, res):
        try:
            d = json.loads(m.value)
            assert isinstance(d, dict) and _ids.is_valid(d.get("event_id")), "no valid 16-digit event_id"
            return d
        except Exception as e:
            conn.execute(DLQ, (m.topic, m.partition, m.offset, m.value.decode(errors="replace")[:2000], f"{type(e).__name__}: {e}"[:300], now_ts()))
            res["dead"] += 1
            return None

    def _event(self, conn, m: Msg, res):
        d = self._decode(conn, m, res)
        if d is None:
            return
        if self._suppressed and d.get("user_id") and subject_hash(d["user_id"]) in self._suppressed:
            res["suppressed"] += 1                       # an erased data subject is never landed again
            return
        conn.execute(KLOG, (m.topic, m.partition, m.offset, bi(d["event_id"]), d.get("event_type"), d.get("source"), d.get("user_id"), ts(m.timestamp)))
        f = self.faults or {}
        if self.rng.random() * 100 < float(f.get("sink_drop_pct", 0) or 0):
            res["dropped"] += 1                          # demo fault: consumed, but never lands (a sink outage)
            return
        landed = self._land(conn, m, d, faults=True)
        res["events"] += 1
        if landed and self.rng.random() * 100 < float(f.get("dup_pct", 0) or 0):
            self._land(conn, m, d, faults=True, suffix="-r", extra_s=3)
            res["duplicated"] += 1

    def _land(self, conn, m: Msg, d: dict | None = None, faults: bool = True, suffix: str = "", extra_s: int = 0):
        if d is None:
            d = json.loads(m.value)
        delay = int((self.faults or {}).get("sink_delay_s", 0) or 0) if faults else 0
        if d.get("_backfill"):                          # history that "already flowed earlier": it landed just after it happened, not now
            landed_at = ts(_parse_iso(d["ts"]) + timedelta(seconds=3))
        else:
            landed_at = ts(datetime.now(timezone.utc) + timedelta(seconds=delay + extra_s))
        p = d.get("payload") if isinstance(d.get("payload"), dict) else {}
        conn.execute(RAW, (f"{m.partition}-{m.offset}{suffix}", m.topic, m.partition, m.offset, bi(d["event_id"]), d.get("source"), d.get("event_type"),
                           p.get("channel"), ts(d.get("ts")), d.get("user_id"), d.get("region"), d.get("schema_version"), js(d.get("payload")), landed_at))
        return True

    def _manifest(self, conn, m: Msg, res):
        d = self._decode(conn, m, res)
        if d is None:
            return
        if self._suppressed and d.get("user_id") and subject_hash(d["user_id"]) in self._suppressed:
            res["suppressed"] += 1
            return
        conn.execute(MAN, (bi(d["event_id"]), d.get("source"), d.get("event_type"), ts(d.get("ts")), d.get("user_id"), d.get("region"), d.get("amount"),
                           d.get("currency"), d.get("order_id"), d.get("offer_id"), d.get("campaign_id"), d.get("channel"), d.get("message_id")))
        res["manifest"] += 1


def _parse_iso(v):
    if not v:
        return None
    return datetime.fromisoformat(str(v).replace("Z", "+00:00")).astimezone(timezone.utc)
