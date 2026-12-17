"""Central configuration. Every threshold and fault parameter lives here."""
from __future__ import annotations

SEED = 42
N_USERS = 4000
START = "2026-12-07 00:00:00"  # Monday, UTC
DAYS = 7

SOURCES = ("web", "mobile_app", "kiosk")
EVENT_TYPES = ("app_open", "menu_view", "search", "add_to_cart", "checkout_start", "order_complete")
STAGES = ("emitted", "gateway", "kafka", "raw", "bronze", "gold")
TRANSITIONS = tuple(zip(STAGES[:-1], STAGES[1:]))
N_PARTITIONS = 12
GATEWAY_PAYLOAD_CAP_KB = 64

# Expected (by-design) filters: not reported as loss.
EXPECTED_FILTERS = {
    ("bronze", "gold"): "Anonymous events (no resolved user_id) are excluded from Gold by design.",
}

# ---- detection thresholds ----
MIN_HOURLY_VOLUME = 10      # ignore hours with fewer expected events
BURST_RATIO = 0.05          # hourly loss ratio that flags an hour
BURST_MIN_LOST = 3
INCIDENT_MIN_LOST = 15
CHRONIC_PCT = 0.03          # sustained loss above this is "chronic"
MIN_GAP_EVENTS = 20         # Kafka offset gap size worth reporting
SESSION_GAP_MIN = 30

# ---- trust score ----
TRUST_WEIGHTS = {"completeness": 0.35, "validity": 0.30, "privacy": 0.20, "consent": 0.15}
TRUST_GREEN = 85
TRUST_GATE = 70             # audiences cannot be exported from sources below this
LOSS_ZERO_AT = 0.06         # 6% transport loss => completeness score 0
INVALID_ZERO_AT = 0.06
LEAK_ZERO_AT = 0.02         # 2% of events leaking PII => privacy score 0
UNKNOWN_CONSENT_ZERO_AT = 0.60

HEADROOM_WARN = 0.80        # peak/quota above this = "running hot" (proactive alert)
RECOMMENDED_HEADROOM = 1.25  # recommended quota = observed peak x 1.25

FX_TO_USD = {"USD": 1.0, "CAD": 0.73}

# ---- fault injection (deterministic demo story) ----
FAULTS = {
    # API gateway rate limit is a QUOTA (requests/min per source). Loss happens only when traffic exceeds it.
    "rate_limit": dict(source="mobile_app", quota_per_min=58),
    # A promo pushes extra mobile traffic through the same quota (Thursday afternoon).
    "promo_surge": dict(day=3, start_hour=12, end_hour=17, participation=0.9, min_sessions=2, max_sessions=4),
    "other_limits": {"web": 120, "kiosk": 80},   # per-minute quotas that are comfortably sized
    "kafka_gap": dict(partitions=(6, 7), day=4, start_hour=12, end_hour=15),
    "drift_rollout": dict(day=4, hour=8, share=0.4, version="5.2.0"),
    "missing_field": dict(source="web", event_type="order_complete", field="store_id", day=5, hour=10, prob=0.15),
    "kiosk_oversize_prob": 0.08,       # order_complete payloads > 64KB
    "kiosk_malformed_prob": 0.002,
    "pii_leak_search": 0.03,
    "pii_leak_note": 0.04,
}
