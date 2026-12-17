"""The REST client and `check_confluent.py --rest`, run against a local HTTP server that imitates Confluent's Kafka REST API v3.
This tests OUR request/response handling over real HTTP. It does not test Confluent Cloud itself."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"          # tests must not read a real local.env

import base64
import io
import json
import os
import sys
import threading
import time
from contextlib import redirect_stdout
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT)); sys.path.insert(0, str(ROOT / "tools"))
from sentinel import ids  # noqa: E402
from sentinel.kafka_rest import KafkaRest, RestError  # noqa: E402

KEY, SECRET, CLUSTER = "ABCD1234KEY", "SUPER-SECRET-VALUE-123", "lkc-test"


class Stub:
    def __init__(self, mode="ok"):
        self.mode, self.seen, self.topics = mode, [], {"existing": 3}
        self.delay, self.fail_keys, self.records = 0.0, set(), []
        self.offsets, outer = {}, self

        class H(BaseHTTPRequestHandler):
            def log_message(s, *a): pass
            def _send(s, code, doc, extra=None):
                b = json.dumps(doc).encode(); s.send_response(code); s.send_header("Content-Type", "application/json"); s.send_header("Content-Length", str(len(b)))
                for k, v in (extra or {}).items(): s.send_header(k, v)
                s.end_headers(); s.wfile.write(b)
            def _handle(s, method):
                body = json.loads(s.rfile.read(int(s.headers.get("Content-Length") or 0)) or b"{}")
                outer.seen.append((method, s.path, s.headers.get("Authorization"), body))
                want = "Basic " + base64.b64encode(f"{KEY}:{SECRET}".encode()).decode()
                if outer.mode == "auth" or s.headers.get("Authorization") != want:
                    return s._send(401, {"error_code": 401, "message": "Unauthorized"})
                base = f"/kafka/v3/clusters/{CLUSTER}"
                if not s.path.startswith(base):
                    return s._send(404, {"error_code": 404, "message": "HTTP 404 Not Found"})
                rest = s.path[len(base):]
                if method == "GET" and rest == "/topics":
                    return s._send(200, {"kind": "KafkaTopicList", "data": [{"topic_name": t, "partitions_count": n} for t, n in outer.topics.items()]})
                if method == "POST" and rest == "/topics":
                    if body["topic_name"] in outer.topics:
                        return s._send(400, {"error_code": 40002, "message": "Topic 'x' already exists."})
                    outer.topics[body["topic_name"]] = body["partitions_count"]
                    return s._send(201, {"topic_name": body["topic_name"]})
                if method == "POST" and rest.startswith("/topics/") and rest.endswith("/records"):
                    topic = rest.split("/")[2]
                    if topic not in outer.topics: return s._send(404, {"error_code": 40403, "message": "This server does not host this topic-partition."})
                    if outer.mode == "forbidden": return s._send(403, {"error_code": 403, "message": "Forbidden"})
                    if outer.mode == "ratelimit": return s._send(429, {"error_code": 429, "message": "Too many requests"}, {"Retry-After": "7"})
                    if body["key"]["data"] in outer.fail_keys: return s._send(403, {"error_code": 403, "message": "Forbidden"})
                    time.sleep(outer.delay)                                            # network latency
                    part = sum(map(ord, body["key"]["data"])) % outer.topics[topic]    # same key -> same partition
                    off = outer.offsets.setdefault((topic, part), 100); outer.offsets[(topic, part)] += 1
                    outer.records.append((topic, body["key"]["data"], body["value"]["data"], part, off))
                    return s._send(200, {"error_code": 200, "cluster_id": CLUSTER, "topic_name": topic, "partition_id": part, "offset": off,
                                         "timestamp": "2026-12-16T14:00:00.000Z", "key": {"type": "STRING"}, "value": {"type": "JSON"}})
                s._send(404, {"error_code": 404, "message": "HTTP 404 Not Found"})
            def do_GET(s): s._handle("GET")
            def do_POST(s): s._handle("POST")

        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.srv.server_address[1]}"

    def stop(self): self.srv.shutdown()


def client(st, secret=SECRET): return KafkaRest(st.url, CLUSTER, KEY, secret)


def test_requests_match_confluents_documented_shape():
    st = Stub()
    try:
        k, eid = client(st), ids.new_event_id()
        assert [t["topic_name"] for t in k.list_topics()] == ["existing"]
        rep = k.produce("existing", eid, {"event_id": eid, "n": 1})
        method, path, auth, body = st.seen[-1]
        assert (method, path) == ("POST", f"/kafka/v3/clusters/{CLUSTER}/topics/existing/records")
        assert auth == "Basic " + base64.b64encode(f"{KEY}:{SECRET}".encode()).decode()            # API key is the username, secret the password
        assert body == {"key": {"type": "STRING", "data": eid}, "value": {"type": "JSON", "data": {"event_id": eid, "n": 1}}}
        assert set(rep) == {"partition", "offset", "timestamp"} and rep["offset"] == 100
        again = k.produce("existing", eid, {"n": 2})
        assert again["partition"] == rep["partition"] and again["offset"] == 101                    # same key, same partition, offset advances
        assert k.produce("existing", eid, {"n": 3}, partition=1) and st.seen[-1][3]["partition_id"] == 1
    finally:
        st.stop()


def test_topic_creation_is_idempotent():
    st = Stub()
    try:
        k = client(st)
        assert k.create_topic("clickstream-ingestion", 6) is True and st.seen[-1][3] == {"topic_name": "clickstream-ingestion", "partitions_count": 6, "replication_factor": 3}
        assert k.create_topic("clickstream-ingestion", 6) is False                                          # already exists: not an error
    finally:
        st.stop()


def test_errors_carry_status_and_retry_after():
    for mode, status in (("auth", 401), ("forbidden", 403), ("ratelimit", 429)):
        st = Stub(mode)
        try:
            try:
                client(st).produce("existing", "1", {}) if mode != "auth" else client(st).list_topics()
                raise AssertionError("should have failed")
            except RestError as e:
                assert e.status == status, (mode, e)
                assert (e.retry_after == "7") == (mode == "ratelimit")
        finally:
            st.stop()
    st = Stub()
    try:
        for bad in (lambda: KafkaRest(st.url, "lkc-wrong", KEY, SECRET).list_topics(), lambda: client(st).produce("no-such-topic", "1", {})):
            try:
                bad(); raise AssertionError("should have failed")
            except RestError as e:
                assert e.status == 404
        try:
            client(st, secret="wrong").list_topics(); raise AssertionError("should have failed")
        except RestError as e:
            assert e.status == 401
    finally:
        st.stop()
    try:
        KafkaRest("http://127.0.0.1:9", CLUSTER, KEY, SECRET, timeout=2).list_topics(); raise AssertionError("should have failed")
    except RestError as e:
        assert e.status == 0 and "cannot connect" in e.message                                       # nothing listening


def run_check(st, *args, env=True):
    for k in ("KAFKA_REST_ENDPOINT", "KAFKA_CLUSTER_ID", "KAFKA_API_KEY", "KAFKA_API_SECRET", "KAFKA_BOOTSTRAP"):
        os.environ.pop(k, None)
    if env:
        os.environ.update(KAFKA_REST_ENDPOINT=st.url, KAFKA_CLUSTER_ID=CLUSTER, KAFKA_API_KEY=KEY, KAFKA_API_SECRET=SECRET, KAFKA_BOOTSTRAP="127.0.0.1:9092")
    sys.modules.pop("check_confluent", None)
    import check_confluent
    buf = io.StringIO()
    with redirect_stdout(buf):
        code = check_confluent.main(["--rest", *args])
    return code, buf.getvalue()


def test_rest_check_passes_creates_topics_and_never_prints_the_secret():
    st = Stub()
    try:
        code, out = run_check(st, "--create-topics")
        assert code == 0 and "FAIL" not in out and "6 of 6 checks passed" in out, out
        assert {"clickstream-ingestion", "clickstream-manifest"} <= set(st.topics) and st.topics["clickstream-ingestion"] == 6 and st.topics["clickstream-manifest"] == 3
        assert SECRET not in out and "ABCD1234KEY" not in out.replace("ABCD...", "")
        assert "reading a message back is not covered by the REST API" in out
        assert ("WARN" in out) or ("is reachable" in out)                                              # the 9092 probe reports one way or the other
    finally:
        st.stop()


def test_rest_check_failures_explain_what_to_fix():
    st = Stub("auth")
    try:
        code, out = run_check(st)
        assert code == 1 and "FAIL  list topics" in out and "wrong API key or secret" in out and SECRET not in out
    finally:
        st.stop()
    st = Stub("forbidden")
    try:
        code, out = run_check(st, "--create-topics")
        assert code == 1 and "FAIL  produce" in out and "ACL" in out
    finally:
        st.stop()
    st = Stub()
    try:
        code, out = run_check(st)                                                                    # topics missing and --create-topics not given
        assert code == 1 and "re-run with --create-topics" in out
        code, out = run_check(st, env=False)
        assert code == 2 and "KAFKA_REST_ENDPOINT" in out and "KAFKA_CLUSTER_ID" in out
    finally:
        st.stop()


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
