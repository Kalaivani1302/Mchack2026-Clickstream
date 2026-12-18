#!/usr/bin/env python3
"""The monitor agent as a service: every N seconds, record trust, raise alerts for NEW problems, resolve cleared ones, optionally post to a webhook.

    python tools/run_monitor.py --interval 300 --webhook https://hooks.slack.com/services/...      (Ctrl+C to stop)
    python tools/run_monitor.py --once
It only observes and notifies. It never changes data.
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
from sentinel import envfile  # noqa: E402
envfile.load_env_file()
from sentinel.monitor import WebhookNotifier, notifier_from_env, run_monitor  # noqa: E402
from sentinel.service import Params, SentinelService  # noqa: E402
from sentinel.warehouse import DEFAULT_URL, Warehouse  # noqa: E402


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--db", default=os.getenv("SENTINEL_DB_URL") or os.getenv("SENTINEL_DB") or DEFAULT_URL)
    ap.add_argument("--interval", type=int, default=300)
    ap.add_argument("--webhook", default=os.getenv("SENTINEL_WEBHOOK_URL"))
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--quota", type=int, default=58, help="the mobile quota to compare demand against (when the gateway is not queried)")
    a = ap.parse_args(argv)
    svc = SentinelService(Warehouse(a.db), Params(quotas={"mobile_app": a.quota}), actor="monitor-agent")
    hooks = [h for h in (WebhookNotifier(a.webhook) if a.webhook else None, notifier_from_env()) if h]   # webhook and/or PagerDuty (PAGERDUTY_ROUTING_KEY)
    print('PagerDuty: ' + ('ON (HIGH and above)' if notifier_from_env() else 'OFF - set PAGERDUTY_ROUTING_KEY in local.env'), flush=True)
    hook = (lambda al: any([h(al) for h in hooks])) if hooks else None
    while True:
        r = run_monitor(svc.wh, svc.load(), hook)
        print(f"{time.strftime('%H:%M:%S')} overall trust {r['trust'].get('overall')} · {len(r['new'])} new alert(s), {len(r['resolved'])} resolved, {r['open']} open" +
              (f", {r['notified']} sent" if hook else ""), flush=True)
        for al in r["new"]:
            print(f"   [{al['severity']}] {al['title']}")
        if a.once:
            return 0
        time.sleep(a.interval)


if __name__ == "__main__":
    sys.exit(main())
