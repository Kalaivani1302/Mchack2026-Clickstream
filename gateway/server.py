#!/usr/bin/env python3
"""Demo API gateway + Kafka + warehouse-sink simulator (Python stdlib only).

Stands in for: API gateway (auth, per-key rate limit, payload cap, envelope check) -> Kafka (partition/offset)
-> sink connector -> warehouse landing table. Every stage writes an append-only JSONL log that Sentinel reads.

DEMO ONLY: /admin/* is unauthenticated fault injection. Never expose this server publicly.
Run:  python gateway/server.py --host 0.0.0.0 --port 8080     (open http://<laptop-ip>:8080 on the phone)
"""
from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
import random
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse
from pathlib import Path

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from sentinel import ids as _ids  # noqa: E402

N_PARTITIONS = 12
ROOT = Path(__file__).resolve().parent.parent
API_KEYS = {"demo-mobile-key": "mobile_app", "demo-pos-key": "pos", "demo-loyalty-key": "loyalty_platform", "demo-campaign-key": "campaign_platform"}
DEFAULT_QUOTAS = {"mobile_app": 58, "pos": 120, "loyalty_platform": 120, "campaign_platform": 120}   # events per minute per key
ENVELOPE_REQUIRED = ("event_id", "event_type", "ts", "user_id")


def _digest(e: dict) -> str:
    """Content hash of an event (ignoring the gateway-added source) to tell a replay from an id collision."""
    return hashlib.sha1(json.dumps({k: v for k, v in e.items() if k != "source"}, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class Gateway:
    def __init__(self, data_dir: str | Path, cap_kb: int = 64, quotas: dict | None = None, seed: int = 7, admin_token: str | None = None,
                 open_admin: bool = False, max_rows: int = 500_000, api_keys: dict | None = None,
                 kafka=None, events_topic: str = "clickstream-ingestion", manifest_topic: str | None = "clickstream-manifest",
                 sink_mode: str = "inline"):
        self.dir = Path(data_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.cap_bytes = cap_kb * 1024
        self.quotas = dict(quotas or DEFAULT_QUOTAS)
        self.faults = dict(sink_drop_pct=0.0, dup_pct=0.0, sink_delay_s=0)   # percentages (0-100) and seconds
        self.rng = random.Random(seed)
        self.lock = threading.Lock()
        self.seed = seed
        self.admin_token, self.open_admin, self.max_rows = admin_token or None, open_admin, max_rows
        self.api_keys = dict(api_keys or API_KEYS)
        if sink_mode not in ("inline", "external") or (sink_mode == "external" and kafka is None):
            raise ValueError("sink_mode must be 'inline', or 'external' together with Kafka")
        self.sink_mode = sink_mode          # inline: this process also plays the warehouse sink. external: a separate loader lands Kafka data
        self.reset_gen, self.reconsume_gen = 0, 0
        self.hw, self.skip_below = {}, {}           # next offset per topic/partition that THIS gateway produced; and the snapshot taken at the last reset
        self._load_epoch()
        self.kafka, self.events_topic, self.manifest_topic = kafka, events_topic, manifest_topic     # kafka: object with produce(topic, key, value) -> {partition, offset}
        self._init_state()
        self.rows = sum(1 for _ in open(self.dir / "attempts.jsonl")) if (self.dir / "attempts.jsonl").exists() else 0

    # ---------------------------------------------------------------- state
    def _init_state(self):
        self.window: dict = {}                 # (source, minute) -> events used
        self.offsets = [0] * N_PARTITIONS
        self.inflight: dict = {}                   # ids being written to Kafka right now (guards concurrent duplicates)
        self.kafka_stats = dict(produced=0, errors=0, manifest_errors=0)
        self.accepted_ids: dict = {}               # event_id -> content hash (a repeat id with different content is a COLLISION, not a replay)
        self.counts = {200: 0, 400: 0, 401: 0, 409: 0, 413: 0, 429: 0, 503: 0}
        self.req_seq = 0
        self.last: list = []
        self.rng = random.Random(self.seed)

    def _note(self, topic, rep):
        """Remember how far we have written in each Kafka partition (from the broker's own delivery report)."""
        if rep is not None and topic:
            p = self.hw.setdefault(topic, {})
            p[str(rep["partition"])] = max(p.get(str(rep["partition"]), 0), int(rep["offset"]) + 1)

    def _load_epoch(self, new: bool = False):
        """The start of the current data session. Persisted so a restart keeps it; a reset starts a new one."""
        f = self.dir / "epoch.txt"
        if new or not f.exists():
            f.write_text(iso(datetime.now(timezone.utc)))
        self.epoch = f.read_text().strip()

    def reset(self):
        with self.lock:
            for f in ("manifest", "attempts", "kafka", "warehouse", "consent"):
                (self.dir / f"{f}.jsonl").write_text("")
            self._init_state()
            self.reset_gen += 1
            self.skip_below = {t: dict(p) for t, p in self.hw.items()}      # everything below these offsets belongs to the data that was just reset
            self._load_epoch(new=True)

    def admin_allowed(self, client_ip: str, token: str | None) -> bool:
        """Admin endpoints change quotas and inject faults. With a token configured they need it; without one they are loopback-only
        (unless open_admin is set explicitly for a trusted LAN demo)."""
        if self.admin_token:
            return hmac.compare_digest((token or "").encode(), self.admin_token.encode())
        return self.open_admin or client_ip in ("127.0.0.1", "::1", "::ffff:127.0.0.1")

    def export(self, name: str) -> bytes | None:
        if name not in ("manifest", "attempts", "kafka", "warehouse", "consent"):
            return None
        with self.lock:
            p = self.dir / f"{name}.jsonl"
            return p.read_bytes() if p.exists() else b""

    def _append(self, name: str, row: dict):
        self.rows += 1
        with open(self.dir / f"{name}.jsonl", "a") as f:
            f.write(json.dumps(row, separators=(",", ":")) + "\n")

    # ---------------------------------------------------------------- API
    def post_events(self, api_key: str | None, body: bytes, declared_len: int | None = None):
        """Returns (status, headers, json_body). Order of checks mirrors a real gateway: auth, size, parse, quota.
        With Kafka configured the slow network write happens OUTSIDE the lock, so concurrent requests do not queue behind each other."""
        now = datetime.now(timezone.utc)
        with self.lock:
            verdict, x = self._admit(api_key, body, declared_len, now)
            if verdict == "done":
                return x
            if self.kafka is None:
                return self._complete(x, None)
        reports = self._produce(x)
        with self.lock:
            return self._complete(x, reports)

    def _admit(self, api_key, body, declared_len, now):
        self.req_seq += 1
        rid = f"req-{self.req_seq:06d}"
        source = self.api_keys.get(api_key or "")
        size = declared_len if declared_len is not None else len(body)
        if source is None:
            return "done", self._reject(401, rid, now, None, [], "invalid or missing API key")
        if self.rows >= self.max_rows:
            self.counts[503] = self.counts.get(503, 0) + 1
            return "done", (503, {}, {"request_id": rid, "error": "demo storage limit reached; an admin can reset it"})
        if size > self.cap_bytes:
            return "done", self._reject(413, rid, now, source, self._peek_ids(body), f"payload {size}B exceeds cap {self.cap_bytes}B")
        try:
            doc = json.loads(body)
            events = doc["events"] if isinstance(doc, dict) and "events" in doc else [doc]
            if not events or not all(isinstance(e, dict) and all(k in e for k in ENVELOPE_REQUIRED) for e in events):
                raise ValueError("envelope fields missing")
            badid = [e["event_id"] for e in events if not _ids.is_valid(e["event_id"])]
            if badid:
                raise ValueError("event_id must be a string of exactly 16 digits (got %r)" % (badid[0],))
        except Exception as e:  # malformed JSON, envelope or event id
            return "done", self._reject(400, rid, now, source, self._peek_ids(body), f"malformed request: {e}")
        known = {**self.inflight, **self.accepted_ids}
        clash = [e["event_id"] for e in events if e["event_id"] in known and known[e["event_id"]] != _digest(e)]
        if clash:   # same id, different content: do NOT treat it as an idempotent replay (that would silently drop a real event)
            return "done", self._reject(409, rid, now, source, [e["event_id"] for e in events], f"event_id collision: {clash[0]} already used by a different event", events=events)
        minute = int(now.timestamp() // 60)
        used = self.window.get((source, minute), 0)
        fresh = []
        for e in events:
            if e["event_id"] not in known and all(e["event_id"] != f["event_id"] for f in fresh):
                fresh.append(e)
        quota = self.quotas.get(source, 120)
        if used + len(fresh) > quota:
            retry = int(60 - now.timestamp() % 60) + 1
            return "done", self._reject(429, rid, now, source, [e["event_id"] for e in events], f"rate limit {quota}/min exceeded",
                                        extra={"Retry-After": str(retry)}, events=events)
        self.window[(source, minute)] = used + len(fresh)
        for e in fresh:
            self.inflight[e["event_id"]] = _digest(e)
        return "go", dict(rid=rid, now=now, source=source, events=events, fresh=fresh, quota=quota, used=used)

    def _produce(self, plan) -> dict:
        """Write each new event to Kafka (no lock held). Returns {event_id: delivery report, or the exception}."""
        out = {}
        for e in plan["fresh"]:
            key = str(e.get("user_id") or e["event_id"])             # same customer -> same partition -> ordered
            try:
                out[e["event_id"]] = self.kafka.produce(self.events_topic, key, {**e, "source": plan["source"]})
            except Exception as ex:
                out[e["event_id"]] = ex
        return out

    def _complete(self, plan, reports):
        rid, now, source, events = plan["rid"], plan["now"], plan["source"], plan["events"]
        fresh_ids = {e["event_id"] for e in plan["fresh"]}
        out, failed = [], 0
        for e in events:
            eid = e["event_id"]
            if eid in fresh_ids:
                rep = reports.get(eid) if reports is not None else None
                self.inflight.pop(eid, None)
                if isinstance(rep, Exception):
                    failed += 1
                    self.kafka_stats["errors"] += 1
                    self._log_attempt(rid, now, source, e, 503, "kafka_unavailable")
                    out.append({"event_id": eid, "result": "kafka_unavailable"})
                    continue
                self._log_attempt(rid, now, source, e, 200, "accepted")
                self.accepted_ids[eid] = _digest(e)
                if rep is not None:
                    self.kafka_stats["produced"] += 1
                    self._note(self.events_topic, rep)
                self._to_kafka_and_sink({**e, "source": source}, now, rep)
                fresh_ids.discard(eid)                                # a repeat of this id later in the same request is a duplicate
                out.append({"event_id": eid, "result": "accepted"})
            else:
                self._log_attempt(rid, now, source, e, 200, "duplicate_ignored")
                out.append({"event_id": eid, "result": "duplicate_ignored"})
        if failed:
            self.counts[503] = self.counts.get(503, 0) + 1
            return 503, {"Retry-After": "2"}, {"request_id": rid, "error": "could not write to Kafka; safe to retry the same request", "results": out}
        self.counts[200] += 1
        return 200, {}, {"request_id": rid, "accepted": len(plan["fresh"]), "results": out,
                         "quota": {"limit": plan["quota"], "used": plan["used"] + len(plan["fresh"])}}

    def post_manifest(self, api_key: str | None, body: bytes):
        """SDK/CDP audit manifest: IDs of every event the client generated (the 'expected' side of reconciliation)."""
        source = self.api_keys.get(api_key or "")
        if source is None:
            return 401, {}, {"error": "invalid or missing API key"}
        try:
            rows = json.loads(body)["events"]
            if not all(_ids.is_valid(r.get("event_id")) for r in rows):
                raise ValueError("bad event_id")
        except Exception:
            return 400, {}, {"error": "malformed manifest (event_id must be a string of exactly 16 digits)"}
        with self.lock:
            for r in rows:
                self._append("manifest", {**r, "source": source})
        if self.kafka is not None and self.manifest_topic:           # best effort: the local copy above is what Sentinel reads today
            from concurrent.futures import ThreadPoolExecutor

            def one(r):                                                  # parallel: each REST produce is ~1-2 s, a serial loop times the caller out
                try:
                    return self.kafka.produce(self.manifest_topic, str(r["event_id"]), {**r, "source": source})
                except Exception as ex:
                    return ex
            with ThreadPoolExecutor(16) as pool:
                reps = list(pool.map(one, rows))
            with self.lock:
                for rep in reps:
                    if isinstance(rep, Exception):
                        self.kafka_stats["manifest_errors"] += 1
                    else:
                        self._note(self.manifest_topic, rep)
        return 200, {}, {"recorded": len(rows)}

    def post_consent(self, api_key: str | None, body: bytes):
        """Consent history is append-only: every grant/withdrawal is kept with its effective time."""
        if self.api_keys.get(api_key or "") is None:
            return 401, {}, {"error": "invalid or missing API key"}
        try:
            r = json.loads(body)
            assert all(k in r for k in ("user_id", "purpose", "status"))
        except Exception:
            return 400, {}, {"error": "malformed consent record"}
        r.setdefault("effective_at", iso(datetime.now(timezone.utc)))
        with self.lock:
            self._append("consent", r)
        return 200, {}, {"recorded": True}

    def backfill(self, source: str, events: list) -> dict:
        """Load HISTORICAL events as if they had flowed through earlier. Not live traffic: no quota use, attempt time = event time.
        With Kafka configured the history is written to the topic as well, so a separate loader lands it like everything else."""
        todo = []
        with self.lock:
            for e in events:
                if e["event_id"] in self.accepted_ids:
                    continue
                self.accepted_ids[e["event_id"]] = _digest(e)
                self._append("attempts", dict(request_id="backfill", event_id=e["event_id"], event_type=e["event_type"], source=source,
                                              status=200, note="backfill", ts_attempt=e["ts"]))
                todo.append(e)
        reports, failed = {}, 0
        if self.kafka is not None and todo:
            from concurrent.futures import ThreadPoolExecutor

            def one(e):
                try:
                    return e["event_id"], self.kafka.produce(self.events_topic, str(e.get("user_id") or e["event_id"]), {**e, "source": source, "_backfill": True})
                except Exception as ex:
                    return e["event_id"], ex
            with ThreadPoolExecutor(8) as ex:
                reports = dict(ex.map(one, todo))
        with self.lock:
            for e in todo:
                rep = reports.get(e["event_id"])
                if isinstance(rep, Exception):
                    failed += 1
                    self.kafka_stats["errors"] += 1
                    self.accepted_ids.pop(e["event_id"], None)
                    continue
                t = datetime.fromisoformat(e["ts"].replace("Z", "+00:00"))
                ev = {**e, "source": source}
                if rep is not None:
                    p, off = int(rep["partition"]), int(rep["offset"])
                    self.kafka_stats["produced"] += 1
                    self._note(self.events_topic, rep)
                else:
                    key = str(e.get("user_id") or e["event_id"])
                    p = int(hashlib.md5(key.encode()).hexdigest(), 16) % N_PARTITIONS
                    off = self.offsets[p]; self.offsets[p] += 1
                self._append("kafka", dict(event=ev, partition=p, offset=off, ts_kafka=e["ts"], topic=self.events_topic if rep is not None else None))
                if self.sink_mode != "external":
                    self._append("warehouse", dict(event=ev, partition=p, offset=off, landed_at=iso(t + timedelta(seconds=3)), landing_id=f"{p}-{off}"))
        return {"backfilled": len(todo) - failed, "failed": failed}

    def replay_sink(self) -> dict:
        """Approved remediation: re-consume Kafka rows the sink never landed (idempotent by partition+offset)."""
        if self.sink_mode == "external":
            with self.lock:
                self.reconsume_gen += 1
                return {"requested": self.reconsume_gen, "mode": "external"}
        with self.lock:
            read = lambda n: [json.loads(l) for l in open(self.dir / f"{n}.jsonl") if l.strip()] if (self.dir / f"{n}.jsonl").exists() else []
            landed = {(r["partition"], r["offset"]) for r in read("warehouse")}
            n = 0
            for r in read("kafka"):
                if (r["partition"], r["offset"]) not in landed:
                    self._append("warehouse", dict(event=r["event"], partition=r["partition"], offset=r["offset"],
                                                   landed_at=iso(datetime.now(timezone.utc)), landing_id=f"{r['partition']}-{r['offset']}"))
                    n += 1
            return {"replayed": n}

    def stats(self) -> dict:
        now = datetime.now(timezone.utc)
        minute = int(now.timestamp() // 60)
        with self.lock:
            def n(name):
                p = self.dir / f"{name}.jsonl"
                return sum(1 for _ in open(p)) if p.exists() else 0
            return dict(time=iso(now), quotas=self.quotas, cap_kb=self.cap_bytes // 1024, rows=self.rows, max_rows=self.max_rows, admin_protected=bool(self.admin_token),
                        kafka=dict(mode="rest" if self.kafka is not None else "off", events_topic=self.events_topic, manifest_topic=self.manifest_topic, sink_mode=self.sink_mode,
                        reset_generation=self.reset_gen, reconsume_generation=self.reconsume_gen, epoch=self.epoch, skip_below=self.skip_below, **self.kafka_stats), used_this_minute={s: self.window.get((s, minute), 0) for s in self.quotas},
                        status_counts={str(k): v for k, v in self.counts.items()}, faults=self.faults,
                        stage_rows=dict(manifest=n("manifest"), attempts=n("attempts"), kafka=n("kafka"), warehouse=n("warehouse"), consent=n("consent")),
                        recent=self.last[-12:])

    def configure(self, cfg: dict) -> dict:
        with self.lock:
            for k in ("sink_drop_pct", "dup_pct", "sink_delay_s"):
                if k in cfg:
                    self.faults[k] = float(cfg[k]) if k != "sink_delay_s" else int(cfg[k])
            if cfg.get("reset_window"):
                self.window.clear()
            if "quota" in cfg:
                self.quotas[cfg.get("source", "mobile_app")] = int(cfg["quota"])
            return dict(faults=self.faults, quotas=self.quotas)

    # ---------------------------------------------------------------- internals
    def _peek_ids(self, body: bytes) -> list:
        try:
            doc = json.loads(body)
            ev = doc["events"] if isinstance(doc, dict) and "events" in doc else [doc]
            return [e["event_id"] for e in ev if isinstance(e, dict) and "event_id" in e]
        except Exception:
            return []     # unparseable: the gateway cannot attribute IDs (realistic)

    def _reject(self, status, rid, now, source, ids, msg, extra=None, events=None):
        self.counts[status] = self.counts.get(status, 0) + 1
        if ids:
            for i, eid in enumerate(ids):
                et = (events[i].get("event_type") if events else None)
                self._append("attempts", dict(request_id=rid, event_id=eid, event_type=et, source=source,
                                              status=status, ts_attempt=iso(now)))
        else:
            self._append("attempts", dict(request_id=rid, event_id=None, event_type=None, source=source,
                                          status=status, ts_attempt=iso(now)))
        self.last.append(dict(request_id=rid, status=status, source=source, events=len(ids) or 1, msg=msg))
        return status, extra or {}, {"request_id": rid, "error": msg}

    def _log_attempt(self, rid, now, source, e, status, note):
        self._append("attempts", dict(request_id=rid, event_id=e["event_id"], event_type=e["event_type"], source=source,
                                      status=status, note=note, ts_attempt=iso(now)))
        self.last.append(dict(request_id=rid, status=status, source=source, events=1, msg=f"{e['event_type']} {note}"))

    def _to_kafka_and_sink(self, e: dict, now: datetime, report: dict | None = None):
        if report is not None:                                      # real Kafka: the broker told us where the event is
            p, off = int(report["partition"]), int(report["offset"])
        else:                                                       # file mode: simulate the topic
            key = str(e.get("user_id") or e["event_id"])
            p = int(hashlib.md5(key.encode()).hexdigest(), 16) % N_PARTITIONS
            off = self.offsets[p]
            self.offsets[p] += 1
        self._append("kafka", dict(event=e, partition=p, offset=off, ts_kafka=iso(now), topic=self.events_topic if report is not None else None))
        if report is not None and self.sink_mode == "external":
            return                                                  # the separate loader lands this event; the gateway only logs the broker's receipt
        if self.rng.random() * 100 < self.faults["sink_drop_pct"]:
            return                                              # sink outage: offset consumed, row never lands
        landed = now + timedelta(seconds=self.faults["sink_delay_s"])
        self._append("warehouse", dict(event=e, partition=p, offset=off, landed_at=iso(landed), landing_id=f"{p}-{off}"))
        if self.rng.random() * 100 < self.faults["dup_pct"]:          # at-least-once redelivery
            self._append("warehouse", dict(event=e, partition=p, offset=off, landed_at=iso(landed + timedelta(seconds=3)),
                                           landing_id=f"{p}-{off}-r"))


class Handler(BaseHTTPRequestHandler):
    gw: Gateway
    protocol_version = "HTTP/1.1"

    def _send(self, status, body, headers=None, ctype="application/json"):
        data = body if isinstance(body, (bytes, bytearray)) else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Api-Key, X-Admin-Token")
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass

    def do_OPTIONS(self):
        self._send(204, b"")

    def _admin_ok(self) -> bool:
        if self.gw.admin_allowed(self.client_address[0], self.headers.get("X-Admin-Token")):
            return True
        self._send(401 if self.gw.admin_token else 403, {"error": "admin endpoint: send X-Admin-Token, or call from the host itself"})
        return False

    def do_GET(self):
        url = urlparse(self.path)
        path = url.path
        if path == "/healthz":
            return self._send(200, {"status": "ok", "time": iso(datetime.now(timezone.utc)), "admin_protected": bool(self.gw.admin_token)})
        if path == "/admin/export":
            if not self._admin_ok():
                return
            data = self.gw.export((parse_qs(url.query).get("name") or [""])[0])
            return self._send(404, {"error": "name must be manifest, attempts, kafka, warehouse or consent"}) if data is None else self._send(200, data, ctype="application/x-ndjson")
        if path in ("/", "/mobile", "/mobile/"):
            return self._send(200, (ROOT / "mobile" / "index.html").read_bytes(), ctype="text/html; charset=utf-8")
        if path == "/v1/stats":
            return self._send(200, self.gw.stats())
        if path == "/v1/contracts":
            return self._send(200, (ROOT / "contracts" / "events.json").read_bytes())
        self._send(404, {"error": "not found"})

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        key = self.headers.get("X-Api-Key")
        path = self.path.split("?")[0]
        if path.startswith("/admin/"):
            if not self._admin_ok():
                self.rfile.read(n)
                return
        if path == "/v1/events":
            body = self.rfile.read(n) if n <= self.gw.cap_bytes else b""     # do not buffer oversized bodies
            if n > self.gw.cap_bytes:
                remaining = n
                while remaining > 0:                                         # drain so the client sees the 413
                    remaining -= len(self.rfile.read(min(65536, remaining)))
            status, hdr, out = self.gw.post_events(key, body, declared_len=n)
            return self._send(status, out, hdr)
        body = self.rfile.read(n)
        if path == "/v1/manifest":
            status, hdr, out = self.gw.post_manifest(key, body)
            return self._send(status, out, hdr)
        if path.startswith("/v1/connect/"):                                      # any source in: a foreign payload is normalised, then follows the normal path
            from sentinel import adapters
            conn = adapters.PRESETS.get(path.rsplit("/", 1)[1])
            if conn is None:
                return self._send(404, {"error": "unknown connector", "available": sorted(adapters.PRESETS)})
            if self.gw.api_keys.get(key or "") != conn.source:
                return self._send(403, {"error": f"this connector is for source '{conn.source}': use that source's API key"})
            try:
                events, manifest, rejected = conn.normalize(json.loads(body))
            except Exception as e:
                return self._send(400, {"error": f"unreadable payload: {e}"})
            if not events:
                return self._send(400, {"error": "no usable records", "rejected": rejected})
            self.gw.post_manifest(key, json.dumps({"events": manifest}).encode())
            status, hdr, out = self.gw.post_events(key, json.dumps({"events": events}).encode(), None)
            return self._send(status, {**out, "connector": conn.name, "normalized": len(events), "rejected": rejected}, hdr)
        if path == "/v1/consent":
            status, hdr, out = self.gw.post_consent(key, body)
            return self._send(status, out, hdr)
        if path == "/admin/backfill":
            d = json.loads(body or b"{}")
            return self._send(200, self.gw.backfill(d.get("source", "mobile_app"), d.get("events", [])))
        if path == "/admin/replay_sink":
            return self._send(200, self.gw.replay_sink())
        if path == "/admin/config":
            return self._send(200, self.gw.configure(json.loads(body or b"{}")))
        if path == "/admin/reset":
            self.gw.reset()
            return self._send(200, {"reset": True})
        self._send(404, {"error": "not found"})


def make_server(host="127.0.0.1", port=8080, data_dir=ROOT / "data" / "live", **kw):
    gw = Gateway(data_dir, **kw)
    handler = type("H", (Handler,), {"gw": gw})
    return ThreadingHTTPServer((host, port), handler), gw


def _env(name, default=None, cast=str):
    v = os.getenv(name)
    return default if v in (None, "") else cast(v)


if __name__ == "__main__":
    from sentinel.envfile import load_env_file
    _loaded = load_env_file()
    ap = argparse.ArgumentParser(description="Demo API gateway. Every option can also be set by an environment variable.")
    ap.add_argument("--host", default=_env("HOST", "0.0.0.0" if os.getenv("PORT") else "127.0.0.1"), help="env HOST (default 0.0.0.0 when PORT is set, else 127.0.0.1)")
    ap.add_argument("--port", type=int, default=_env("PORT", 8080, int), help="env PORT")
    ap.add_argument("--quota", type=int, default=_env("MOBILE_QUOTA", 58, int), help="mobile_app events/min, env MOBILE_QUOTA")
    ap.add_argument("--cap-kb", type=int, default=_env("CAP_KB", 64, int), help="env CAP_KB")
    ap.add_argument("--data-dir", default=_env("DATA_DIR", str(ROOT / "data" / "live")), help="env DATA_DIR")
    ap.add_argument("--admin-token", default=_env("ADMIN_TOKEN"), help="env ADMIN_TOKEN: required for /admin/* when set")
    ap.add_argument("--open-admin", action="store_true", default=_env("OPEN_ADMIN", "0") == "1",
                    help="env OPEN_ADMIN=1: allow /admin/* from any address without a token (trusted LAN demos only)")
    ap.add_argument("--max-rows", type=int, default=_env("MAX_ROWS", 500_000, int), help="stop accepting events after this many log rows (disk guard)")
    ap.add_argument("--api-keys-json", default=_env("API_KEYS_JSON"), help='env API_KEYS_JSON: {"<key>": "<source>"} replaces the demo keys')
    from sentinel import BUILD, __version__
    ap.add_argument("--version", action="version", version=f"sentinel {__version__} ({BUILD})")
    ap.add_argument("--no-kafka", action="store_true", default=_env("KAFKA_DISABLED", "0") == "1",
                    help="env KAFKA_DISABLED=1: ignore the Kafka settings and run in file mode (safe for practice runs)")
    ap.add_argument("--sink", choices=("inline", "external"), default=_env("SINK_MODE", "inline"),
                    help="env SINK_MODE. inline: the gateway also simulates the warehouse sink. external: a separate loader (tools/run_sink.py) lands Kafka data in DuckDB")
    ap.add_argument("--events-topic", default=_env("KAFKA_EVENTS_TOPIC", "clickstream-ingestion"), help="env KAFKA_EVENTS_TOPIC")
    ap.add_argument("--manifest-topic", default=_env("KAFKA_MANIFEST_TOPIC", "clickstream-manifest"), help="env KAFKA_MANIFEST_TOPIC")
    a = ap.parse_args()
    keys = json.loads(a.api_keys_json) if a.api_keys_json else None
    kafka, kvars = None, {k: os.getenv(k) for k in ("KAFKA_REST_ENDPOINT", "KAFKA_CLUSTER_ID", "KAFKA_API_KEY", "KAFKA_API_SECRET")}
    if not a.no_kafka and any(kvars.values()):
        absent = [k for k, v in kvars.items() if not v]
        if absent:
            sys.exit("Kafka is partly configured; also set: " + ", ".join(absent))
        from sentinel.kafka_rest import KafkaRest
        kafka = KafkaRest(kvars["KAFKA_REST_ENDPOINT"], kvars["KAFKA_CLUSTER_ID"], kvars["KAFKA_API_KEY"], kvars["KAFKA_API_SECRET"],
                          timeout=float(os.getenv("KAFKA_TIMEOUT_S", "5")))
    if a.sink == "external" and kafka is None:
        sys.exit("--sink external needs Kafka: set the four KAFKA_* settings (and do not use --no-kafka)")
    srv, gw = make_server(a.host, a.port, a.data_dir, sink_mode=a.sink, cap_kb=a.cap_kb, quotas={**DEFAULT_QUOTAS, "mobile_app": a.quota}, admin_token=a.admin_token,
                          open_admin=a.open_admin, max_rows=a.max_rows, api_keys=keys, kafka=kafka, events_topic=a.events_topic, manifest_topic=a.manifest_topic)
    mode = "token required" if a.admin_token else ("OPEN to any address" if a.open_admin else "loopback only")
    if _loaded:
        print(f"config: loaded {len(_loaded)} setting(s) from local.env (names only: {', '.join(sorted(_loaded))})", flush=True)
    print(f"sentinel {__version__} ({BUILD})", flush=True)
    print(f"gateway on http://{a.host}:{a.port}  quota(mobile)={a.quota}/min cap={a.cap_kb}KB data={a.data_dir}  admin: {mode}  keys: {'custom' if keys else 'DEMO KEYS'}  sink: {a.sink}", flush=True)
    print(f"kafka: {'REST ' + kvars['KAFKA_REST_ENDPOINT'] + ' topic ' + a.events_topic + ' (cluster ' + kvars['KAFKA_CLUSTER_ID'] + ')' if kafka else ('OFF (disabled by --no-kafka: nothing is sent to your cluster)' if a.no_kafka else 'OFF (events are simulated in files)')}", flush=True)
    if not a.admin_token and a.host not in ("127.0.0.1", "localhost", "::1") and not a.open_admin:
        print("note: bound to a network address without ADMIN_TOKEN, so /admin/* only works from this machine", flush=True)
    srv.serve_forever()
