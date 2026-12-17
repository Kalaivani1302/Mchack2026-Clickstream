"""The offer -> order -> loyalty journey: contracts, lineage, and what each event feeds."""
from __future__ import annotations

import json
from pathlib import Path

from .schema import SchemaRegistry

ROOT = Path(__file__).resolve().parent.parent
CONTRACTS = json.loads((ROOT / "contracts" / "events.json").read_text())
SOURCE_TRUSTED = {s: v["trusted_amounts"] for s, v in CONTRACTS["sources"].items()}
POINTS_PER_UNIT = CONTRACTS["loyalty_rule"]["points_per_currency_unit"]

# What each event type feeds downstream (drives "affected metrics / dashboards / audiences").
EVENT_ASSETS = {
    "offer_viewed": dict(metrics=["offer_reach"], dashboards=["Campaign Performance"], audiences=[]),
    "offer_activated": dict(metrics=["offer_activation_rate", "offer_conversion"], dashboards=["Campaign Performance"],
                            audiences=["Activated, no purchase"]),
    "order_completed": dict(metrics=["offer_conversion", "daily_sales"], dashboards=["Campaign Performance", "Daily Sales"],
                            audiences=["Activated, no purchase", "Win-back"]),
    "loyalty_points_credited": dict(metrics=["points_liability"], dashboards=["Loyalty Ledger"], audiences=[]),
}
_C = lambda m, d, a=(): dict(metrics=list(m), dashboards=list(d), audiences=list(a))
EVENT_ASSETS.update({
    "campaign_audience_assigned": _C(["audience_size"], ["Campaign Delivery"]),
    "campaign_message_suppressed": _C(["suppression_rate"], ["Campaign Delivery", "Consent Compliance"]),
    "campaign_message_sent": _C(["send_volume"], ["Campaign Delivery"]),
    "campaign_message_delivered": _C(["delivery_rate"], ["Campaign Delivery"]),
    "campaign_message_failed": _C(["delivery_rate", "bounce_rate"], ["Campaign Delivery"], ["Suppression list"]),
    "campaign_message_opened": _C(["open_rate"], ["Campaign Performance"]),
    "campaign_message_clicked": _C(["click_rate"], ["Campaign Performance"]),
    "campaign_message_dismissed": _C(["dismiss_rate"], ["Campaign Performance"]),
    "campaign_message_replied": _C(["reply_rate"], ["Campaign Performance"]),
    "campaign_message_unsubscribed": _C(["unsubscribe_rate"], ["Campaign Delivery", "Consent Compliance"], ["Suppression list"]),
    "campaign_message_complaint": _C(["complaint_rate"], ["Campaign Delivery", "Consent Compliance"], ["Suppression list"]),
    "offer_clicked": _C(["offer_click_rate"], ["Campaign Performance"]),
    "offer_redeemed": _C(["redemption_rate", "offer_conversion"], ["Campaign Performance", "Daily Sales"], ["Activated, no purchase"]),
    "offer_expired": _C(["offer_expiry_rate"], ["Campaign Performance"]),
    "offer_removed": _C(["offer_removal_rate"], ["Campaign Performance"]),
})
HIGH_RISK_TYPES = {"order_completed", "loyalty_points_credited", "campaign_message_unsubscribed", "campaign_message_complaint", "offer_redeemed"}
CONSEQUENCE = {
    "campaign_message_unsubscribed": "Opt-outs may be missed: customers could be messaged again after unsubscribing (compliance risk).",
    "campaign_message_complaint": "Spam complaints may be missed, putting sender reputation and compliance at risk.",
    "campaign_message_failed": "Delivery and bounce rates are understated; bad addresses may stay on the audience.",
    "campaign_message_delivered": "Delivery rate is unreliable, so open and click rates are measured against the wrong base.",
    "campaign_message_opened": "Open rate is understated.", "campaign_message_clicked": "Click rate is understated.",
    "campaign_message_sent": "Send volume is understated.", "campaign_message_suppressed": "Suppression (consent) reporting is incomplete.",
    "campaign_audience_assigned": "Audience size and control-group reporting are unreliable.", "offer_redeemed": "Offer redemption and conversion are understated.",
    "order_completed": "Offer conversion and daily sales are understated; customers may be wrongly placed in the win-back audience.",
    "offer_activated": "Offer activation and conversion rates are unreliable.",
    "offer_viewed": "Offer reach is understated.",
    "loyalty_points_credited": "Customers may be owed points; points liability is unreliable.",
}


def registry() -> SchemaRegistry:
    return SchemaRegistry(CONTRACTS["events"])


def affected(event_types) -> dict:
    out = dict(metrics=[], dashboards=[], audiences=[])
    for et in event_types:
        for k, v in EVENT_ASSETS.get(et, {}).items():
            out[k] += [x for x in v if x not in out[k]]
    return out
