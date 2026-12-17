"""Produce a batch of demo events to the gateway -> Kafka."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))

from gateway.sim_client import SimClient

c = SimClient("http://localhost:8080", "mobile_app", seed=42)

events = [
    c.event("offer_viewed",            "user-001", "US", {**c.common(), "offer_id": "offer-1", "campaign_id": "camp-1", "channel": "push"}),
    c.event("offer_activated",         "user-001", "US", {**c.common(), "offer_id": "offer-1", "campaign_id": "camp-1", "channel": "push"}),
    c.event("order_completed",         "user-001", "US", {**c.common(), "order_id": "ord-001", "order_total": 120.0, "currency": "USD", "channel": "in_app"}),
    c.event("loyalty_points_credited", "user-001", "US", {**c.common(), "order_id": "ord-001", "points": 120, "ledger_id": "led-001"}),
    c.event("offer_viewed",            "user-002", "CA", {**c.common(), "offer_id": "offer-1", "campaign_id": "camp-1", "channel": "push"}),
    c.event("order_completed",         "user-002", "CA", {**c.common(), "order_id": "ord-002", "order_total": 85.5,  "currency": "USD", "channel": "in_app"}),
    c.event("offer_viewed",            "user-003", "US", {**c.common(), "offer_id": "offer-2", "campaign_id": "camp-1", "channel": "email"}),
    c.event("offer_activated",         "user-003", "US", {**c.common(), "offer_id": "offer-2", "campaign_id": "camp-1", "channel": "email"}),
    c.event("order_completed",         "user-003", "US", {**c.common(), "order_id": "ord-003", "order_total": 200.0, "currency": "USD", "channel": "in_app"}),
    c.event("loyalty_points_credited", "user-003", "US", {**c.common(), "order_id": "ord-003", "points": 200, "ledger_id": "led-002"}),
]

st, out = c.send(events)
print(f"events   -> {st}: {out}")
