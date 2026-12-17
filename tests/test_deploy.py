"""Deployment tests: the gateway runs as a SEPARATE PROCESS configured only by environment variables, and the smoke tool checks it from outside."""
from __future__ import annotations

import os as _os

_os.environ["SENTINEL_ENV_FILE"] = "/nonexistent/none.env"          # tests must not read a real local.env

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from gateway.server import Gateway, make_server  # noqa: E402


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Deployed:
    """Start `python gateway/server.py` exactly as a host would: configuration only through environment variables."""
    def __init__(self, **env):
        self.port, self.tmp = free_port(), tempfile.mkdtemp()
        clean = {k: v for k, v in os.environ.items() if not k.startswith("KAFKA_") and k not in ("ADMIN_TOKEN", "OPEN_ADMIN", "API_KEYS_JSON", "MOBILE_QUOTA", "CAP_KB", "MAX_ROWS", "SENTINEL_ADMIN_TOKEN")}
        e = {**clean, "PORT": str(self.port), "HOST": "127.0.0.1", "DATA_DIR": self.tmp, **{k: str(v) for k, v in env.items()}}
        self.proc = subprocess.Popen([sys.executable, str(ROOT / "gateway" / "server.py")], env=e, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        self.base = f"http://127.0.0.1:{self.port}"
        for _ in range(60):
            try:
                urllib.request.urlopen(self.base + "/healthz", timeout=1)
                break
            except Exception:
                time.sleep(0.1)
        else:
            self.stop()
            raise RuntimeError("gateway did not start")

    def stop(self):
        self.proc.terminate()
        try:
            self.out = self.proc.communicate(timeout=5)[0]
        except Exception:
            self.proc.kill()
            self.out = ""


def smoke(d, *args):
    clean = {k: v for k, v in os.environ.items() if k not in ("ADMIN_TOKEN", "SENTINEL_ADMIN_TOKEN")}
    r = subprocess.run([sys.executable, str(ROOT / "tools" / "smoke_deployed.py"), "--base", d.base, *args], capture_output=True, text=True, timeout=180, env=clean)
    return r.returncode, r.stdout


def test_configured_only_by_environment_and_reports_it():
    d = Deployed(ADMIN_TOKEN="s3cret", MOBILE_QUOTA=20, CAP_KB=32)
    try:
        st = json.loads(urllib.request.urlopen(d.base + "/v1/stats").read())
        assert st["quotas"]["mobile_app"] == 20 and st["cap_kb"] == 32 and st["admin_protected"] is True
        assert json.loads(urllib.request.urlopen(d.base + "/healthz").read())["admin_protected"] is True
    finally:
        d.stop()
    assert "admin: token required" in d.out and "DEMO KEYS" in d.out


def test_full_smoke_against_a_protected_deployment():
    d = Deployed(ADMIN_TOKEN="s3cret", MOBILE_QUOTA=20)
    try:
        code, out = smoke(d, "--admin-token", "s3cret", "--expect-admin-protected")
    finally:
        d.stop()
    assert code == 0 and "FAIL" not in out, out
    for needle in ("anonymous callers are refused", "a burst over the quota is rate limited", "Sentinel finds every rejected event as missing at the gateway",
                   "Sentinel attributes them to the rate limit", "after the replay none of them is missing", "different event reusing an id is rejected (409)"):
        assert needle in out, needle
    assert " 0 failed" in out


def test_smoke_without_the_admin_token_still_checks_the_api_and_skips_the_rest():
    d = Deployed(ADMIN_TOKEN="s3cret", MOBILE_QUOTA=20)
    try:
        code, out = smoke(d, "--expect-admin-protected")
    finally:
        d.stop()
    assert code == 0 and "SKIP" in out and "no admin access to read the gateway logs" in out, out
    assert "anonymous callers are refused on /admin" in out


def test_smoke_reports_failure_when_the_deployment_is_wrong():
    d = Deployed(MOBILE_QUOTA=20)                                    # no token: loopback admin only
    try:
        code, out = smoke(d, "--expect-admin-protected")
    finally:
        d.stop()
    assert code == 1 and "FAIL  anonymous callers are refused" in out, out      # loopback callers are allowed, so the "protected" expectation fails


def test_admin_rules():
    g = Gateway(tempfile.mkdtemp())
    assert g.admin_allowed("127.0.0.1", None) and g.admin_allowed("::1", None)          # no token: this machine only
    assert not g.admin_allowed("203.0.113.9", None) and not g.admin_allowed("10.0.0.7", "anything")
    t = Gateway(tempfile.mkdtemp(), admin_token="abc")
    assert t.admin_allowed("203.0.113.9", "abc") and not t.admin_allowed("203.0.113.9", "abd") and not t.admin_allowed("127.0.0.1", None)   # a token is required even locally
    o = Gateway(tempfile.mkdtemp(), open_admin=True)
    assert o.admin_allowed("203.0.113.9", None)                                          # explicit trusted-LAN switch


def test_storage_guard_stops_accepting_events_instead_of_filling_the_disk():
    import threading
    srv, gw = make_server("127.0.0.1", 0, tempfile.mkdtemp(), max_rows=8)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        from gateway.sim_client import SimClient
        c = SimClient(f"http://127.0.0.1:{srv.server_address[1]}")
        codes = [c.send([c.event("offer_viewed", "u", "US", dict(offer_id="O", campaign_id="C", channel="in_app"))])[0] for _ in range(12)]
        assert codes[0] == 200 and 503 in codes and codes.count(200) < 12
    finally:
        srv.shutdown()


def test_remote_sync_lets_the_control_tower_run_elsewhere():
    from sentinel.live import LiveStore, live_report, sync_from_gateway
    d = Deployed(ADMIN_TOKEN="tok")
    try:
        sys.path.insert(0, str(ROOT / "tests"))
        from test_live import campaign, Env
        # produce traffic on the deployed process with the standard scenario client
        from gateway.sim_client import SimClient
        c = SimClient(d.base)
        e = c.event("offer_viewed", "u1", "US", dict(offer_id="O", campaign_id="C", channel="in_app"))
        c.manifest([e]); assert c.send([e])[0] == 200
        tmp = tempfile.mkdtemp()
        sizes = sync_from_gateway(d.base, tmp, "tok")
        assert sizes["manifest"] == 1 and sizes["warehouse"] == 1
        try:
            sync_from_gateway(d.base, tmp, "wrong")
            raise AssertionError("a wrong token must not be able to export")
        except Exception as ex:
            assert "401" in str(ex)
        assert live_report(LiveStore(tmp), grace_s=60)["rec"]["summary"]["expected"] == 1
    finally:
        d.stop()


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
