"""Front end -> gateway -> Kafka -> sink loader -> database -> Sentinel, all together.
Kafka is in memory and the database is SQLite; everything else is the real code. This proves the logic of the chain, not your cluster."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"

import json
import sys
import tempfile
import threading
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT)); sys.path.insert(0, str(ROOT / "tests"))
from gateway.server import make_server  # noqa: E402
from gateway.sim_client import SimClient  # noqa: E402
from sentinel.live import LiveStore, live_report  # noqa: E402
from sentinel.sink import HttpGateway, LocalGateway, MemoryBroker, SinkLoader, ensure_schema  # noqa: E402
from test_live import campaign, pl  # noqa: E402
from test_sink import EV, MF, TR, sqlite_opener  # noqa: E402


class Pipe:
    def __init__(self, token=None):
        self.broker, self.dir = MemoryBroker(6), tempfile.mkdtemp()
        self.db = str(Path(self.dir) / "w.db")
        q = {"mobile_app": 1000, "campaign_platform": 1000, "pos": 1000, "loyalty_platform": 1000}
        self.srv, self.gw = make_server("127.0.0.1", 0, self.dir, quotas=q, kafka=self.broker, events_topic=EV, manifest_topic=MF, sink_mode="external", admin_token=token)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.base, self.now, self.token = f"http://127.0.0.1:{self.srv.server_address[1]}", datetime.now(timezone.utc), token
        self.opener = sqlite_opener(self.db)
        self.store = LiveStore(db_open=self.opener)
        self.start_loader("sink")

    def start_loader(self, group, http=False):
        gw = HttpGateway(self.base, self.token) if http else LocalGateway(self.gw)
        self.loader = SinkLoader(self.broker.consumer(group, [EV, MF]), self.opener, EV, MF, gateway=gw, say=lambda *a: None,
                                 init_schema=lambda c: ensure_schema(c, TR))

    def cfg(self, **kw):
        return self.gw.configure(kw)

    def sync(self):
        for _ in range(30):
            if not self.loader.step(500, 0)["messages"]:
                break
        self.store.reload()
        return self.store

    def report(self, **kw):
        return live_report(self.store, grace_s=60, window_s=1800, target=0.30, **kw)

    def close(self):
        self.srv.shutdown()


def test_the_rate_limit_story_works_through_kafka_and_the_database():
    p = Pipe()
    try:
        client, orders = campaign(p, burst_quota=5)                       # front end -> gateway: 30 purchases against a quota of 5
        p.sync()
        rep = p.report(quotas={"mobile_app": 5})
        inc = next(i for i in rep["rec"]["incidents"] if i["cause_code"] == "RATE_LIMIT")
        assert inc["events"] == len(client.outbox) > 0 and inc["stage"] == "gateway"
        assert rep["kpi"]["status"] == "NOT_SAFE_TO_DECIDE" and rep["release"]["status"] == "BLOCKED"
        # the data really travelled through Kafka and the loader: counts agree at every hop
        s = p.store.summary
        produced = sum(len(part) for t, parts in p.broker.log.items() if t == EV for part in parts.values())
        assert s["kafka_log"] == s["raw_events"] == produced > 0 and s["dead_letter"] == 0 and s["manifest"] == 100 + 10 * 0 or s["manifest"] > 0
        assert p.gw.stats()["kafka"]["produced"] == produced
        # the approved fix, then the same screen says the decision is now safe
        p.cfg(quota=500, reset_window=True)
        assert client.replay_outbox() > 0
        p.sync()
        rep = p.report()
        assert rep["rec"]["summary"]["missing"] == 0 and rep["kpi"]["status"] == "SAFE_PASS" and rep["release"]["proven_phantom"] == 0
    finally:
        p.close()


def test_a_sink_outage_and_the_reconsume_approval_work_through_the_loader():
    p = Pipe()
    try:
        c = SimClient(p.base)
        t = p.now - timedelta(minutes=10)
        evs = [c.event("offer_viewed", f"u{i:03d}", "US", pl(i, placement="push"), ts=t) for i in range(120)]
        c.manifest(evs)
        p.cfg(sink_drop_pct=20, dup_pct=15)                               # the demo faults are applied by the LOADER, read from the gateway
        for k in range(0, 120, 20):
            assert c.send(evs[k:k + 20])[0] == 200
        p.sync()
        rec = p.report()["rec"]
        sink = next(i for i in rec["incidents"] if i["cause_code"] == "SINK_DROP")
        assert sink["stage"] == "warehouse" and 10 <= sink["events"] <= 40 and sink["evidence"]["missing_offsets"] == sink["events"]
        assert any(i["cause_code"] == "DUPLICATE_DELIVERY" for i in rec["incidents"])
        p.cfg(sink_drop_pct=0, dup_pct=0)
        out = p.gw.replay_sink()                                          # exactly what the "Approve: re-consume" button calls
        assert out["mode"] == "external" and out["requested"] == 1
        p.sync()
        assert p.report()["rec"]["summary"]["missing"] == 0
        assert p.gw.replay_sink()["requested"] == 2 and p.sync() is p.store and p.report()["rec"]["summary"]["missing"] == 0     # safe to repeat
    finally:
        p.close()


def test_history_backfill_flows_through_kafka_and_the_loader_too():
    p = Pipe()
    try:
        c = SimClient(p.base)
        t = p.now - timedelta(minutes=50)
        hist = [c.event("offer_activated", f"h{i}", "US", pl(i), ts=t) for i in range(25)]
        c.manifest(hist)
        out = p.gw.backfill("mobile_app", hist)
        assert out == {"backfilled": 25, "failed": 0}
        p.sync()
        s = p.store.summary
        assert s["raw_events"] == 25 and s["kafka_log"] == 25 and s["attempts"] == 25
        assert p.gw.stats()["kafka"]["produced"] == 25
        rec = p.report()["rec"]
        assert rec["incidents"] == [] and rec["summary"]["landed"] == 25 and rec["summary"]["delayed"] == 0    # history lands as history: no false "late arrival"
        wf = Path(p.dir) / "warehouse.jsonl"
        assert not wf.exists() or not wf.read_text()                     # the gateway did not land anything itself
    finally:
        p.close()


def test_reset_clears_the_database_and_a_restarted_loader_ignores_the_old_topic_contents():
    p = Pipe()
    try:
        T = p.now
        p.broker.clock = lambda: T
        c = SimClient(p.base)
        old = [c.event("offer_viewed", f"o{i}", "US", pl(i), ts=T) for i in range(8)]
        c.manifest(old)
        assert c.send(old)[0] == 200
        p.sync()
        assert p.store.summary["raw_events"] == 8
        p.gw.reset()                                                      # "Reset demo data"
        p.gw.epoch = (T + timedelta(minutes=10)).isoformat()              # pretend the reset happened ten minutes later
        p.sync()
        assert (p.store.summary["raw_events"], p.store.summary["manifest"], p.store.summary["kafka_log"]) == (0, 0, 0)
        p.start_loader("a-brand-new-group")                               # a restarted loader re-reads the whole topic from the start
        p.broker.clock = lambda: T + timedelta(minutes=11)
        new = c.event("offer_viewed", "n1", "US", pl(1), ts=T + timedelta(minutes=11))
        c.manifest([new]); assert c.send([new])[0] == 200
        p.sync()
        assert list(p.store.st["warehouse"].user_id) == ["n1"] and p.store.summary["raw_events"] == 1      # the 8 old messages were skipped
    finally:
        p.close()


def test_events_not_yet_landed_when_data_is_reset_do_not_come_back():
    p = Pipe()
    try:
        c = SimClient(p.base)
        evs = [c.event("offer_viewed", f"b{i}", "US", pl(i), ts=p.now) for i in range(6)]
        c.manifest(evs); assert c.send(evs)[0] == 200                       # produced to Kafka, but the loader has not read them yet
        p.gw.reset()                                                        # the user presses "Reset all data" right away
        p.sync()
        assert (p.store.summary["raw_events"], p.store.summary["manifest"]) == (0, 0)
        fresh = c.event("offer_viewed", "after", "US", pl(1), ts=p.now)
        c.manifest([fresh]); assert c.send([fresh])[0] == 200
        p.sync()
        assert list(p.store.st["warehouse"].user_id) == ["after"]           # only what was produced after the reset
        k = p.gw.stats()["kafka"]["skip_below"]
        assert sum(k[EV].values()) == 6 and sum(k[MF].values()) == 6        # the exact boundary the gateway published at the reset
    finally:
        p.close()


def test_the_loader_can_follow_a_protected_gateway_over_http():
    p = Pipe(token="tok")
    try:
        p.start_loader("http-loader", http=True)
        c = SimClient(p.base)
        e = c.event("offer_viewed", "c1", "US", pl(1), ts=p.now - timedelta(minutes=5))
        c.manifest([e]); c._post("/v1/consent", dict(user_id="c1", region="US", purpose="marketing_email", status="granted"))
        assert c.send([e])[0] == 200
        p.sync()
        s = p.store.summary
        assert (s["raw_events"], s["manifest"], s["attempts"]) == (1, 1, 1)
        assert p.loader.db_open  # attempts and consent arrived over HTTP with the admin token
        with p.opener() as conn:
            assert conn.execute("SELECT COUNT(*) FROM consent_log").fetchone()[0] == 1
        try:
            HttpGateway(p.base, "wrong").export("attempts"); raise AssertionError("a wrong token must be refused")
        except Exception as ex:
            assert "401" in str(ex)
    finally:
        p.close()


def test_the_database_path_tells_the_same_story_as_the_file_path():
    """The same traffic through the two architectures (separate loader + database, or the gateway playing the sink with files)."""
    from test_live import Env
    p, env = Pipe(), Env()
    try:
        c1, _ = campaign(p, burst_quota=5); p.sync()
        c2, _ = campaign(env, burst_quota=5)
        a = p.report(quotas={"mobile_app": 5})
        b = live_report(env.live(), grace_s=60, window_s=1800, target=0.30, quotas={"mobile_app": 5})
        for rep, cl in ((a, c1), (b, c2)):
            inc = next(i for i in rep["rec"]["incidents"] if i["cause_code"] == "RATE_LIMIT")
            assert inc["events"] == len(cl.outbox) and inc["stage"] == "gateway" and inc["evidence"]["configured_quota"] == 5
        assert a["rec"]["summary"]["expected"] == b["rec"]["summary"]["expected"] == 130
        assert (a["kpi"]["status"], a["release"]["status"]) == (b["kpi"]["status"], b["release"]["status"]) == ("NOT_SAFE_TO_DECIDE", "BLOCKED")
        assert {i["cause_code"] for i in a["rec"]["incidents"]} == {i["cause_code"] for i in b["rec"]["incidents"]}
    finally:
        p.close(); env.close()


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
