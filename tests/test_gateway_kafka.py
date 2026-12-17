"""The gateway writing to Kafka over REST. Runs against a local imitation of Confluent's REST API (real HTTP), not against Confluent."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"          # tests must not read a real local.env

import json
import sys
import tempfile
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT)); sys.path.insert(0, str(ROOT / "tests"))
from test_kafka_rest import CLUSTER, KEY, SECRET, Stub  # noqa: E402
from gateway.server import make_server  # noqa: E402
from gateway.sim_client import SimClient  # noqa: E402
from sentinel.kafka_rest import KafkaRest  # noqa: E402
from sentinel.live import LiveStore, live_report  # noqa: E402

TOPIC, MANIFEST = "clickstream-ingestion", "clickstream-manifest"


class Rig:
    def __init__(self, mode="ok", delay=0.0, manifest_topic_exists=True):
        self.st = Stub(mode)
        self.st.topics[TOPIC] = 6
        if manifest_topic_exists:
            self.st.topics[MANIFEST] = 3
        self.st.delay = delay
        self.dir = tempfile.mkdtemp()
        self.srv, self.gw = make_server("127.0.0.1", 0, self.dir, quotas={"mobile_app": 1000, "campaign_platform": 1000, "pos": 1000, "loyalty_platform": 1000},
                                        kafka=KafkaRest(self.st.url, CLUSTER, KEY, SECRET, timeout=5), events_topic=TOPIC, manifest_topic=MANIFEST)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.base = f"http://127.0.0.1:{self.srv.server_address[1]}"
        self.c = SimClient(self.base)
        self.t = datetime.now(timezone.utc) - timedelta(minutes=10)

    def ev(self, user="c1", **kw):
        return self.c.event("offer_viewed", user, "US", dict(offer_id="O", campaign_id="C", channel="in_app", **kw), ts=self.t)

    def rows(self, name):
        p = Path(self.dir) / f"{name}.jsonl"
        return [json.loads(l) for l in p.read_text().splitlines() if l.strip()] if p.exists() else []

    def stop(self):
        self.srv.shutdown(); self.st.stop()


def test_accepted_events_are_written_to_kafka_and_the_real_partition_and_offset_are_logged():
    r = Rig()
    try:
        e1, e2 = r.ev("c1"), r.ev("c2")
        assert r.c.send([e1, e2])[0] == 200
        recs = r.st.records
        assert [x[0] for x in recs] == [TOPIC, TOPIC] and [x[1] for x in recs] == ["c1", "c2"]            # keyed by customer
        assert recs[0][2]["event_id"] == e1["event_id"] and recs[0][2]["source"] == "mobile_app" and recs[0][2]["payload"]["channel"] == "in_app"
        kaf = {k["event"]["event_id"]: k for k in r.rows("kafka")}
        assert (kaf[e1["event_id"]]["partition"], kaf[e1["event_id"]]["offset"]) == (recs[0][3], recs[0][4])   # what the broker reported
        assert kaf[e1["event_id"]]["topic"] == TOPIC
        s = json.loads(urllib.request.urlopen(r.base + "/v1/stats").read())["kafka"]
        assert s["mode"] == "rest" and s["produced"] == 2 and s["errors"] == 0 and s["events_topic"] == TOPIC
    finally:
        r.stop()


def test_a_replay_is_not_written_to_kafka_twice_and_a_collision_is_rejected():
    r = Rig()
    try:
        e = r.ev("c1")
        assert r.c.send([e])[0] == 200
        st, out = r.c.send([e])
        assert st == 200 and out["results"][0]["result"] == "duplicate_ignored" and len(r.st.records) == 1
        assert r.c._post("/v1/events", {"events": [dict(e, user_id="other")]})[0] == 409 and len(r.st.records) == 1
    finally:
        r.stop()


def test_parallel_requests_do_not_queue_behind_the_slow_network_call():
    r = Rig(delay=0.25)
    try:
        evs = [r.ev(f"c{i}") for i in range(12)]
        t0 = time.time()
        with ThreadPoolExecutor(12) as ex:
            codes = list(ex.map(lambda e: SimClient(r.base)._post("/v1/events", {"events": [e]})[0], evs))
        took = time.time() - t0
        assert codes == [200] * 12 and len(r.st.records) == 12
        assert took < 1.5, f"12 requests of 0.25s each took {took:.2f}s: they were serialised"              # serial would be 3.0s
        assert len({(x[3], x[4]) for x in r.st.records}) == 12                                              # distinct offsets
    finally:
        r.stop()


def test_concurrent_duplicate_requests_write_the_event_once():
    r = Rig(delay=0.3)
    try:
        e = r.ev("c1")
        with ThreadPoolExecutor(6) as ex:
            res = list(ex.map(lambda _: SimClient(r.base)._post("/v1/events", {"events": [e]}), range(6)))
        assert all(code == 200 for code, _ in res) and len(r.st.records) == 1
        assert sum(1 for _, out in res if out["results"][0]["result"] == "accepted") == 1
    finally:
        r.stop()


def test_a_kafka_failure_is_a_retryable_503_and_the_retry_succeeds_exactly_once():
    r = Rig("forbidden")
    try:
        e = r.ev("c1")
        r.c.manifest([e])
        st, out = r.c.send([e])
        assert st == 503 and out["results"][0]["result"] == "kafka_unavailable" and len(r.st.records) == 0
        assert any(a["status"] == 503 and a["event_id"] == e["event_id"] for a in r.rows("attempts"))
        assert e["event_id"] not in r.gw.accepted_ids                                                        # not marked accepted
        rep = live_report(LiveStore(r.dir), grace_s=60)["rec"]                                               # the radar names the cause
        miss = rep["events"][rep["events"].event_id == e["event_id"]].iloc[0]
        assert (miss.state, miss.stage_lost, miss.cause) == ("missing", "gateway", "KAFKA_UNAVAILABLE")
        r.st.mode = "ok"                                                                                     # Kafka recovers; the client retries the same event
        assert r.c.send([e])[0] == 200 and len(r.st.records) == 1
        assert live_report(LiveStore(r.dir), grace_s=60)["rec"]["summary"]["missing"] == 0
    finally:
        r.stop()


def test_a_partly_failed_batch_retries_without_duplicating_what_already_succeeded():
    r = Rig()
    try:
        good, bad = r.ev("c-good"), r.ev("c-bad")
        r.st.fail_keys.add("c-bad")
        st, out = r.c.send([good, bad])
        assert st == 503 and [x["result"] for x in out["results"]] == ["accepted", "kafka_unavailable"] and len(r.st.records) == 1
        r.st.fail_keys.clear()
        st, out = r.c.send([good, bad])                                                                      # the SDK resends the whole batch
        assert st == 200 and [x["result"] for x in out["results"]] == ["duplicate_ignored", "accepted"]
        assert sorted(x[1] for x in r.st.records) == ["c-bad", "c-good"]                                      # each written exactly once
    finally:
        r.stop()


def test_manifest_is_copied_to_its_topic_but_a_failure_there_never_fails_the_request():
    r = Rig()
    try:
        e = r.ev("c1")
        assert r.c.manifest([e])[0] == 200
        assert [(x[0], x[1]) for x in r.st.records] == [(MANIFEST, e["event_id"])] and r.rows("manifest")[0]["event_id"] == e["event_id"]
    finally:
        r.stop()
    r = Rig(manifest_topic_exists=False)
    try:
        e = r.ev("c1")
        assert r.c.manifest([e])[0] == 200 and len(r.rows("manifest")) == 1                                   # local record kept
        assert json.loads(urllib.request.urlopen(r.base + "/v1/stats").read())["kafka"]["manifest_errors"] == 1
    finally:
        r.stop()


def test_configured_from_environment_in_a_separate_process():
    sys.path.insert(0, str(ROOT / "tests"))
    from test_deploy import Deployed
    st = Stub(); st.topics[TOPIC] = 6
    d = Deployed(KAFKA_REST_ENDPOINT=st.url, KAFKA_CLUSTER_ID=CLUSTER, KAFKA_API_KEY=KEY, KAFKA_API_SECRET=SECRET)
    try:
        c = SimClient(d.base)
        e = c.event("offer_viewed", "c1", "US", dict(offer_id="O", campaign_id="C", channel="in_app"))
        assert c.send([e])[0] == 200 and [x[0] for x in st.records] == [TOPIC]
        k = json.loads(urllib.request.urlopen(d.base + "/v1/stats").read())["kafka"]
        assert k["mode"] == "rest" and k["produced"] == 1
    finally:
        d.stop(); st.stop()
    assert "kafka: REST" in d.out and SECRET not in d.out                                                    # the secret is never logged
    # a half-configured Kafka is refused at start-up instead of silently running in file mode
    import subprocess, os
    p = subprocess.run([sys.executable, str(ROOT / "gateway" / "server.py")], capture_output=True, text=True, timeout=20,
                       env={**{k: v for k, v in os.environ.items() if not k.startswith("KAFKA_")}, "KAFKA_REST_ENDPOINT": "https://x", "PORT": "0", "HOST": "127.0.0.1"})
    assert p.returncode != 0 and "also set: KAFKA_CLUSTER_ID, KAFKA_API_KEY, KAFKA_API_SECRET" in p.stderr


def test_the_no_kafka_switch_keeps_file_mode_even_when_all_settings_exist():
    sys.path.insert(0, str(ROOT / "tests"))
    from test_deploy import Deployed
    st = Stub(); st.topics[TOPIC] = 6
    d = Deployed(KAFKA_REST_ENDPOINT=st.url, KAFKA_CLUSTER_ID=CLUSTER, KAFKA_API_KEY=KEY, KAFKA_API_SECRET=SECRET, KAFKA_DISABLED=1)
    try:
        k = json.loads(urllib.request.urlopen(d.base + "/v1/stats").read())["kafka"]
        c = SimClient(d.base)
        e = c.event("offer_viewed", "c1", "US", dict(offer_id="O", campaign_id="C", channel="in_app"))
        assert k["mode"] == "off" and c.send([e])[0] == 200
        assert st.records == [] and st.seen == []                                   # nothing at all was sent to the cluster
    finally:
        d.stop(); st.stop()
    assert "disabled by --no-kafka" in d.out and SECRET not in d.out


def test_external_sink_mode_from_the_command_line_and_its_guard():
    sys.path.insert(0, str(ROOT / "tests"))
    import subprocess, os
    from test_deploy import Deployed
    st = Stub(); st.topics[TOPIC] = 6
    d = Deployed(KAFKA_REST_ENDPOINT=st.url, KAFKA_CLUSTER_ID=CLUSTER, KAFKA_API_KEY=KEY, KAFKA_API_SECRET=SECRET, SINK_MODE="external")
    try:
        c = SimClient(d.base)
        e = c.event("offer_viewed", "c1", "US", dict(offer_id="O", campaign_id="C", channel="in_app"))
        assert c.send([e])[0] == 200 and len(st.records) == 1
        k = json.loads(urllib.request.urlopen(d.base + "/v1/stats").read())["kafka"]
        assert k["sink_mode"] == "external" and k["reset_generation"] == 0
        wh = Path(d.tmp) / "warehouse.jsonl"
        assert not wh.exists() or not wh.read_text()                                  # the gateway does not play the warehouse any more
        req = urllib.request.Request(d.base + "/admin/replay_sink", data=b"{}", method="POST", headers={"Content-Type": "application/json"})
        out = json.loads(urllib.request.urlopen(req).read())
        assert out == {"requested": 1, "mode": "external"}                           # a request for the loader, not an action by the gateway
    finally:
        d.stop(); st.stop()
    assert "sink: external" in d.out
    p = subprocess.run([sys.executable, str(ROOT / "gateway" / "server.py"), "--sink", "external"], capture_output=True, text=True, timeout=20,
                       env={**{k: v for k, v in os.environ.items() if not k.startswith("KAFKA_")}, "PORT": "0", "HOST": "127.0.0.1", "SENTINEL_ENV_FILE": "/nonexistent"})
    assert p.returncode != 0 and "--sink external needs Kafka" in p.stderr


def test_the_full_smoke_test_passes_with_the_gateway_in_kafka_mode():
    import subprocess
    sys.path.insert(0, str(ROOT / "tests"))
    from test_deploy import Deployed
    st = Stub(); st.topics[TOPIC] = 6; st.topics[MANIFEST] = 3
    d = Deployed(KAFKA_REST_ENDPOINT=st.url, KAFKA_CLUSTER_ID=CLUSTER, KAFKA_API_KEY=KEY, KAFKA_API_SECRET=SECRET, ADMIN_TOKEN="tok", MOBILE_QUOTA=20)
    try:
        r = subprocess.run([sys.executable, str(ROOT / "tools" / "smoke_deployed.py"), "--base", d.base, "--admin-token", "tok", "--expect-admin-protected"],
                           capture_output=True, text=True, timeout=240)
        assert r.returncode == 0 and " 0 failed" in r.stdout and "FAIL" not in r.stdout, r.stdout
        produced = [x for x in st.records if x[0] == TOPIC]
        assert len(produced) >= 45 and len({x[2]["event_id"] for x in produced}) == len(produced)         # every accepted event written exactly once
        assert all(isinstance(x[3], int) and isinstance(x[4], int) for x in produced)
    finally:
        d.stop(); st.stop()


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for n, f in tests:
        try:
            f(); print(f"PASS  {n}")
        except Exception as e:
            import traceback; failed += 1; print(f"FAIL  {n}: {type(e).__name__}: {e}"); traceback.print_exc()
    print(f"\n{len(tests) - failed}/{len(tests)} passed   (against a local imitation of the REST API, not Confluent)")
    sys.exit(1 if failed else 0)
