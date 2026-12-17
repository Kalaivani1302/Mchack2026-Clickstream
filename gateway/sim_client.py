"""Headless stand-in for the mobile SDK: builds contract-valid events, keeps an outbox, retries on 429.

Used by tests and by `python gateway/sim_client.py --promo` to drive the gateway without a phone.
"""
from __future__ import annotations

import json
import random
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from sentinel import ids  # noqa: E402

KEYS = {"mobile_app": "demo-mobile-key", "pos": "demo-pos-key", "loyalty_platform": "demo-loyalty-key", "campaign_platform": "demo-campaign-key"}


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


class SimClient:
    def __init__(self, base: str, source: str = "mobile_app", seed: int | None = None):
        self.base, self.source, self.key = base.rstrip("/"), source, KEYS[source]
        self.rng = random.Random(seed) if seed is not None else random.SystemRandom()   # unseeded clients must never share an id stream
        self.outbox: list[dict] = []          # events not yet accepted (the SDK retry queue)
        self.sent = 0

    def _post(self, path, doc, raw: bytes | None = None, key=None):
        body = raw if raw is not None else json.dumps(doc).encode()
        req = urllib.request.Request(self.base + path, data=body, method="POST",
                                     headers={"Content-Type": "application/json", "X-Api-Key": key or self.key})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.status, json.loads(r.read() or b"{}")
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read() or b"{}")

    # ---- event factories (contract-valid) ----
    def event(self, etype, user, region, payload, ts=None):
        ts = ts or datetime.now(timezone.utc)
        return dict(event_id=ids.new_event_id(ts, rng=self.rng), event_type=etype, ts=iso(ts),
                    user_id=user, region=region, schema_version=1, payload=payload)

    def common(self, ver="5.1.0"):
        return dict(app_version=ver, device_id="dev-sim")

    def manifest(self, events, amounts: dict | None = None):
        rows = []
        for e in events:
            p = e["payload"]
            rows.append(dict(event_id=e["event_id"], event_type=e["event_type"], ts=e["ts"], user_id=e["user_id"], region=e["region"],
                             amount=p.get("order_total") if isinstance(p.get("order_total"), (int, float)) else
                             (float(p["order_total"]) if isinstance(p.get("order_total"), str) else None),
                             currency=p.get("currency"), order_id=p.get("order_id"), offer_id=p.get("offer_id"),
                             campaign_id=p.get("campaign_id"), channel=p.get("channel"), message_id=p.get("message_id")))
        return self._post("/v1/manifest", {"events": rows})

    def send(self, events, retries=0, sleep=0.0):
        """One request per batch. On 429 keep the events in the outbox (SDK queue)."""
        st, out = self._post("/v1/events", {"events": events})
        tries = 0
        while st == 429 and tries < retries:
            time.sleep(sleep)
            st, out = self._post("/v1/events", {"events": events})
            tries += 1
        if st == 200:
            self.sent += len(events)
        else:
            self.outbox.extend(events)
        return st, out

    def replay_outbox(self):
        pending, self.outbox = self.outbox, []
        if not pending:
            return 0
        st, _ = self.send(pending)
        return len(pending) if st == 200 else 0
