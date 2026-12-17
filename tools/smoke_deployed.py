#!/usr/bin/env python3
"""Smoke test for a DEPLOYED gateway: black-box API checks, then the rate-limit story end to end with Sentinel's reconciliation.

    python tools/smoke_deployed.py --base https://your-gateway.example.com --admin-token SECRET
    python tools/smoke_deployed.py --base http://127.0.0.1:8080                 # local, loopback admin
Options: --expect-admin-protected (assert /admin/* refuses anonymous callers)  --skip-ratelimit  --reset-after (DELETES the gateway's logs)
Exit code 0 = every check passed (skipped checks are listed). The test leaves its events in the gateway's logs.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from sentinel import ids  # noqa: E402

KEYS = {"mobile_app": "demo-mobile-key", "pos": "demo-pos-key", "loyalty_platform": "demo-loyalty-key", "campaign_platform": "demo-campaign-key"}
RESULTS: list[tuple[str, str, str]] = []


def http(method, url, body=None, headers=None, timeout=20):
    data = body if isinstance(body, (bytes, type(None))) else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, {k.lower(): v for k, v in r.headers.items()}, r.read()
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read()
    except Exception as e:  # connection refused, DNS, TLS, timeout
        return 0, {}, str(e).encode()


def check(name, ok, detail=""):
    RESULTS.append((name, "PASS" if ok else "FAIL", detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"   [{detail}]" if detail else ""), flush=True)
    return ok


def skip(name, why):
    RESULTS.append((name, "SKIP", why))
    print(f"  SKIP  {name}   [{why}]", flush=True)


def main():
    from sentinel.envfile import load_env_file
    load_env_file()
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    ap.add_argument("--admin-token", default=os.getenv("ADMIN_TOKEN") or os.getenv("SENTINEL_ADMIN_TOKEN"))
    ap.add_argument("--expect-admin-protected", action="store_true")
    ap.add_argument("--skip-ratelimit", action="store_true")
    ap.add_argument("--reset-after", action="store_true")
    a = ap.parse_args()
    base = a.base.rstrip("/")
    adm = {"X-Admin-Token": a.admin_token} if a.admin_token else {}
    now = datetime.now(timezone.utc)
    old = now - timedelta(minutes=5)                       # back-dated so reconciliation windows have already elapsed
    post = lambda path, doc, key=None, h=None: (lambda r: (r[0], r[1], json.loads(r[2] or b"{}") if r[2][:1] in (b"{", b"[") else {}))(
        http("POST", base + path, doc, {"Content-Type": "application/json", **({"X-Api-Key": key} if key else {}), **(h or {})}))
    ev = lambda et, user, payload, t=old: dict(event_id=ids.new_event_id(t), event_type=et, ts=t.strftime("%Y-%m-%dT%H:%M:%S.000Z"), user_id=user, region="US", schema_version=1, payload=payload)
    man = lambda e: dict(event_id=e["event_id"], event_type=e["event_type"], ts=e["ts"], user_id=e["user_id"], region="US", channel=e["payload"].get("channel"),
                         amount=e["payload"].get("order_total"), currency=e["payload"].get("currency"), order_id=e["payload"].get("order_id"))

    print(f"\nSmoke test against {base}\n")
    print("1. The deployment is up")
    st, _, b = http("GET", base + "/healthz")
    if not check("health check answers 200", st == 200 and b'"ok"' in b, f"HTTP {st}"):
        print("\nCannot reach the gateway; stopping.")
        return 2
    st, _, b = http("GET", base + "/")
    check("phone app is served at /", st == 200 and b"Rewards Demo" in b, f"HTTP {st}")
    st, _, b = http("GET", base + "/v1/contracts")
    check("event contract is served", st == 200 and len(json.loads(b)["events"]) >= 19, f"HTTP {st}")
    st, _, b = http("GET", base + "/v1/stats")
    stats = json.loads(b) if st == 200 else {}
    check("stats endpoint reports quotas", "quotas" in stats, f"quota(mobile)={stats.get('quotas', {}).get('mobile_app')}")
    quota, cap_kb = stats.get("quotas", {}).get("mobile_app", 0), stats.get("cap_kb", 64)

    print("2. Requests are validated")
    good = ev("offer_viewed", "smoke-1", dict(offer_id="OFF-SMOKE", campaign_id="CMP-SMOKE", channel="in_app", app_version="smoke", device_id="smoke"))
    check("a bad API key is refused (401)", post("/v1/events", {"events": [good]}, "not-a-key")[0] == 401)
    check("an event id that is not 16 digits is refused (400)", post("/v1/events", {"events": [dict(good, event_id="evt_123")]}, KEYS["mobile_app"])[0] == 400)
    check("an event id sent as a JSON number is refused (400)", post("/v1/events", {"events": [dict(good, event_id=int(good["event_id"]))]}, KEYS["mobile_app"])[0] == 400)
    check("unparseable JSON is refused (400)", http("POST", base + "/v1/events", b"{not json", {"X-Api-Key": KEYS["mobile_app"]})[0] == 400)
    check(f"a payload over {cap_kb} KB is refused (413)", http("POST", base + "/v1/events", b"x" * ((cap_kb + 8) * 1024), {"X-Api-Key": KEYS["pos"]})[0] == 413)

    print("3. Every source can deliver")
    sends = {
        "mobile_app": ev("offer_viewed", "smoke-1", good["payload"]),
        "pos": ev("order_completed", "smoke-2", dict(order_id="SMK-T1", order_total=9.5, currency="USD", store_id="S1", channel="pos", app_version="pos", device_id="t")),
        "loyalty_platform": ev("loyalty_points_credited", "smoke-2", dict(order_id="SMK-T1", points=9, ledger_id="SMK-L1")),
        "campaign_platform": ev("campaign_message_sent", "smoke-3", dict(campaign_id="CMP-SMOKE", channel="email", message_id="SMK-M1", email_type="promotional", template_id="T1")),
    }
    for src, e in sends.items():
        post("/v1/manifest", {"events": [man(e)]}, KEYS[src])
        st, _, out = post("/v1/events", {"events": [e]}, KEYS[src])
        check(f"{src} event accepted (200)", st == 200 and out.get("accepted") == 1, f"HTTP {st}")
    st, _, out = post("/v1/events", {"events": [sends["mobile_app"]]}, KEYS["mobile_app"])
    check("an identical replay is ignored, not duplicated", st == 200 and out["results"][0]["result"] == "duplicate_ignored")
    st, _, out = post("/v1/events", {"events": [dict(sends["mobile_app"], user_id="someone-else")]}, KEYS["mobile_app"])
    check("a different event reusing an id is rejected (409)", st == 409)
    check("consent history is recorded", post("/v1/consent", dict(user_id="smoke-1", region="US", purpose="marketing_email", status="granted"), KEYS["mobile_app"])[0] == 200)

    print("4. Admin access")
    anon = http("POST", base + "/admin/config", b"{}", {"Content-Type": "application/json"})[0]
    if a.expect_admin_protected:
        check("anonymous callers are refused on /admin (401/403)", anon in (401, 403), f"HTTP {anon}")
        check("a wrong admin token is refused", http("POST", base + "/admin/config", b"{}", {"X-Admin-Token": "wrong"})[0] in (401, 403))
    else:
        print(f"  info  anonymous /admin call returned HTTP {anon} (pass --expect-admin-protected to assert it is refused)")
    can_admin = http("GET", base + "/admin/export?name=consent", None, adm)[0] == 200
    if a.admin_token or not a.expect_admin_protected:
        check("admin export works with the supplied credentials", can_admin, "" if can_admin else "needs --admin-token, or run it on the gateway host")
    else:
        skip("admin export", "no admin token supplied")

    print("5. The rate-limit story, end to end")
    if a.skip_ratelimit or not quota or quota > 300:
        skip("rate limit", "skipped by option or quota above 300")
    elif not can_admin:
        skip("rate limit with reconciliation", "no admin access to read the gateway logs")
    else:
        n = 2 * quota + 5                                   # more than two minutes' worth of quota, so a minute boundary cannot hide a rejection
        orders = [ev("order_completed", f"smoke-b{i}", dict(order_id=f"SMK-B{i}", order_total=10.0 + i % 7, currency="USD", store_id="S1", channel="in_app",
                                                              offer_id="OFF-SMOKE", app_version="smoke", device_id="smoke")) for i in range(n)]
        post("/v1/manifest", {"events": [man(e) for e in orders]}, KEYS["mobile_app"])
        rejected, retry_after = [], None
        for e in orders:
            st, h, _ = post("/v1/events", {"events": [e]}, KEYS["mobile_app"])
            if st == 429:
                rejected.append(e); retry_after = retry_after or h.get("retry-after")
        check("a burst over the quota is rate limited (429)", len(rejected) >= 1, f"{len(rejected)} of {n} rejected")
        check("the 429 tells the client when to retry", bool(retry_after and retry_after.isdigit()), f"Retry-After={retry_after}")
        try:
            from sentinel.live import LiveStore, live_report, sync_from_gateway
            tmp = tempfile.mkdtemp(prefix="smoke-")
            sync_from_gateway(base, tmp, a.admin_token)
            rep = live_report(LiveStore(tmp), grace_s=60)
            ev_df = rep["rec"]["events"]
            ids_rej = {e["event_id"] for e in rejected}
            bad = ev_df[ev_df.event_id.isin(ids_rej)]
            check("Sentinel finds every rejected event as missing at the gateway", len(bad) == len(rejected) and (bad.state == "missing").all() and (bad.stage_lost == "gateway").all())
            check("Sentinel attributes them to the rate limit", (bad.cause == "RATE_LIMIT").all())
            http("POST", base + "/admin/config", json.dumps(dict(quota=quota * 10, source="mobile_app", reset_window=True)).encode(), {"Content-Type": "application/json", **adm})
            ok = all(post("/v1/events", {"events": [e]}, KEYS["mobile_app"])[0] == 200 for e in rejected)
            check("after raising the quota, replaying the rejected events succeeds", ok)
            http("POST", base + "/admin/config", json.dumps(dict(quota=quota, source="mobile_app", reset_window=True)).encode(), {"Content-Type": "application/json", **adm})
            sync_from_gateway(base, tmp, a.admin_token)
            ev2 = live_report(LiveStore(tmp), grace_s=60)["rec"]["events"]
            after = ev2[ev2.event_id.isin(ids_rej)]
            check("after the replay none of them is missing", len(after) == len(rejected) and not (after.state == "missing").any(), "states: " + str({k: int(v) for k, v in after.state.value_counts().items()}))
        except ImportError as e:
            skip("reconciliation checks", f"Sentinel dependencies not installed here ({e})")
    if a.reset_after and can_admin:
        http("POST", base + "/admin/reset", b"{}", {"Content-Type": "application/json", **adm})
        print("  info  gateway logs were reset")

    fails = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"\n{sum(r[1] == 'PASS' for r in RESULTS)} passed, {len(fails)} failed, {sum(r[1] == 'SKIP' for r in RESULTS)} skipped")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
