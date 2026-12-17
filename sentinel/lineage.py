"""Lineage graph: stage -> table -> model -> dashboard/audience -> activation."""
from __future__ import annotations

from collections import deque

EDGES = [
    ("gateway.gravitee", "kafka.prd_clickstream"),
    ("kafka.prd_clickstream", "raw.prd_clickstream_na_custom_v1"),
    ("raw.prd_clickstream_na_custom_v1", "bronze.stg_csdl_event"),
    ("bronze.stg_csdl_event", "gold.fct_session"),
    ("bronze.stg_csdl_event", "gold.fct_funnel"),
    ("bronze.stg_csdl_event", "gold.fct_orders"),
    ("bronze.stg_csdl_event", "gold.dim_user_rfm"),
    ("gold.fct_session", "dashboard.engagement"),
    ("gold.fct_funnel", "dashboard.funnel_performance"),
    ("gold.fct_orders", "dashboard.daily_sales"),
    ("gold.dim_user_rfm", "audience.rfm_segments"),
    ("gold.dim_user_rfm", "model.propensity_v1"),
    ("model.propensity_v1", "audience.high_propensity"),
    ("audience.rfm_segments", "activation.email_platform"),
    ("audience.high_propensity", "activation.email_platform"),
]

EVENT_TYPE_USAGE = {
    "app_open": ["gold.fct_session"],
    "menu_view": ["gold.fct_session", "gold.fct_funnel"],
    "search": ["gold.fct_session"],
    "add_to_cart": ["gold.fct_funnel"],
    "checkout_start": ["gold.fct_funnel"],
    "order_complete": ["gold.fct_orders", "gold.fct_funnel", "gold.dim_user_rfm"],
}
FIELD_USAGE = {
    "cart_value": ["bronze.stg_csdl_event", "gold.fct_funnel"],
    "order_value": ["gold.fct_orders", "gold.dim_user_rfm"],
    "payment_type": ["gold.fct_orders"],
    "store_id": ["gold.fct_orders", "gold.fct_funnel"],
    "promo_code": [],
    "loyalty_email": [],
}


def downstream(nodes: list[str]) -> list[str]:
    adj: dict[str, list[str]] = {}
    for a, b in EDGES:
        adj.setdefault(a, []).append(b)
    seen, q = set(), deque(nodes)
    while q:
        n = q.popleft()
        for m in adj.get(n, []):
            if m not in seen:
                seen.add(m)
                q.append(m)
    return sorted(seen - set(nodes))


def _bucket(start: list[str]) -> dict:
    down = sorted(set(start) | set(downstream(start)))
    pick = lambda p: [n for n in down if n.startswith(p)]
    return {"tables": pick("bronze.") + pick("gold."), "models": pick("model."),
            "dashboards": pick("dashboard."), "audiences": pick("audience."), "activation": pick("activation.")}


def impact_for_event_types(event_types: list[str]) -> dict:
    return _bucket(sorted({n for et in event_types for n in EVENT_TYPE_USAGE.get(et, [])}))


def impact_for_field(field: str) -> dict:
    return _bucket(FIELD_USAGE.get(field, []))
