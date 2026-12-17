"""The private config file: parsing, precedence, and that secrets never reach logs or the shareable tree."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"

import os
import re
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT)); sys.path.insert(0, str(ROOT / "tests"))
from sentinel import envfile  # noqa: E402

SECRET = "cfltTESTSECRET/with+symbols=="


def test_parse_handles_comments_quotes_export_and_symbols_in_values():
    got = envfile.parse(f'# comment\n\nA=1\nexport B = two words \nC="quoted value"\nD=\'single\'\nKAFKA_API_SECRET={SECRET}\nbad line\n9X=nope\nE=\n')
    assert got == {"A": "1", "B": "two words", "C": "quoted value", "D": "single", "KAFKA_API_SECRET": SECRET, "E": ""}


def test_real_environment_variables_win_and_only_names_are_returned():
    f = Path(tempfile.mkdtemp()) / "local.env"
    f.write_text(f"ONLY_IN_FILE=file\nBOTH=from-file\nKAFKA_API_SECRET={SECRET}\n")
    os.environ.pop("ONLY_IN_FILE", None); os.environ.pop("KAFKA_API_SECRET", None); os.environ["BOTH"] = "from-shell"
    try:
        names = envfile.load_env_file(f)
        assert sorted(names) == ["KAFKA_API_SECRET", "ONLY_IN_FILE"] and os.environ["BOTH"] == "from-shell" and os.environ["ONLY_IN_FILE"] == "file"
        assert SECRET not in " ".join(names)
    finally:
        for k in ("ONLY_IN_FILE", "BOTH", "KAFKA_API_SECRET"):
            os.environ.pop(k, None)
    assert envfile.load_env_file("/nonexistent/x.env") == []                                  # a missing file is fine


def test_gateway_reads_the_file_starts_in_kafka_mode_and_logs_names_only():
    from test_kafka_rest import CLUSTER, KEY, Stub
    from test_deploy import free_port
    st = Stub(); st.topics["clickstream-ingestion"] = 6
    port, data = free_port(), tempfile.mkdtemp()
    f = Path(tempfile.mkdtemp()) / "local.env"
    f.write_text(f"KAFKA_REST_ENDPOINT={st.url}\nKAFKA_CLUSTER_ID={CLUSTER}\nKAFKA_API_KEY={KEY}\nKAFKA_API_SECRET={SECRET.replace('cfltTEST', 'cfltTEST')}\n"
                 "KAFKA_EVENTS_TOPIC=clickstream-ingestion\nADMIN_TOKEN=tok123\n")
    # the stub only accepts the stub's own secret, so write that one for a real round trip
    from test_kafka_rest import SECRET as STUB_SECRET
    f.write_text(f.read_text().replace(SECRET, STUB_SECRET))
    env = {k: v for k, v in os.environ.items() if not k.startswith("KAFKA_") and k not in ("ADMIN_TOKEN",)}
    env.update(SENTINEL_ENV_FILE=str(f), PORT=str(port), HOST="127.0.0.1", DATA_DIR=data)
    p = subprocess.Popen([sys.executable, str(ROOT / "gateway" / "server.py")], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        import time, json
        for _ in range(60):
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=1); break
            except Exception:
                time.sleep(0.1)
        k = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{port}/v1/stats").read())["kafka"]
        assert k["mode"] == "rest" and k["events_topic"] == "clickstream-ingestion"
        from gateway.sim_client import SimClient
        c = SimClient(f"http://127.0.0.1:{port}")
        e = c.event("offer_viewed", "c1", "US", dict(offer_id="O", campaign_id="C", channel="in_app"))
        assert c.send([e])[0] == 200 and len(st.records) == 1                                  # the file's credentials were used to write to "Kafka"
    finally:
        p.terminate(); out = p.communicate(timeout=5)[0]; st.stop()
    assert "loaded 6 setting(s) from local.env" in out and "KAFKA_API_SECRET" in out          # names are listed...
    assert STUB_SECRET not in out and "tok123" not in out                                      # ...values never are


def test_the_connectivity_check_also_reads_the_file():
    from test_kafka_rest import CLUSTER, KEY, SECRET as STUB_SECRET, Stub
    st = Stub(); st.topics["clickstream-ingestion"] = 6; st.topics["clickstream-manifest"] = 3
    f = Path(tempfile.mkdtemp()) / "local.env"
    f.write_text(f"KAFKA_REST_ENDPOINT={st.url}\nKAFKA_CLUSTER_ID={CLUSTER}\nKAFKA_API_KEY={KEY}\nKAFKA_API_SECRET={STUB_SECRET}\n")
    env = {k: v for k, v in os.environ.items() if not k.startswith("KAFKA_")}
    env["SENTINEL_ENV_FILE"] = str(f)
    try:
        r = subprocess.run([sys.executable, str(ROOT / "tools" / "check_confluent.py"), "--rest"], env=env, capture_output=True, text=True, timeout=60)
    finally:
        st.stop()
    assert r.returncode == 0 and "6 of 6 checks passed" in r.stdout and STUB_SECRET not in r.stdout + r.stderr, r.stdout + r.stderr


SECRET_SHAPES = [re.compile(r"cflt[A-Za-z0-9+/]{30,}"), re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"), re.compile(r"AKIA[0-9A-Z]{16}")]


def test_no_secret_is_present_in_the_shareable_project_tree():
    ignore = {"local.env", ".env", ".env.local", "secrets.toml"}
    bad = []
    for p in ROOT.rglob("*"):
        if not p.is_file() or p.name in ignore or any(x in p.parts for x in ("__pycache__", ".git")) or p.stat().st_size > 2_000_000:
            continue
        try:
            t = p.read_text()
        except Exception:
            continue
        if any(rx.search(t) for rx in SECRET_SHAPES):
            bad.append(str(p.relative_to(ROOT)))
    assert not bad, f"secret-looking text in: {bad}"
    gi = (ROOT / ".gitignore").read_text().splitlines()
    assert {"local.env", ".env", "deploy/.env", ".streamlit/secrets.toml"} <= set(gi)           # the private files are git-ignored


if __name__ == "__main__":
    tests = [(n, f) for n, f in sorted(globals().items()) if n.startswith("test_") and callable(f)]
    failed = 0
    for n, f in tests:
        try:
            f(); print(f"PASS  {n}")
        except Exception as e:
            import traceback; failed += 1; print(f"FAIL  {n}: {type(e).__name__}: {e}"); traceback.print_exc()
    print(f"\n{len(tests) - failed}/{len(tests)} passed")
    sys.exit(1 if failed else 0)
