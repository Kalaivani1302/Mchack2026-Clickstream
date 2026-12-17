"""Builds contracts/events.json (and contracts/examples.json) from one compact definition of campaign events and channels.

Run:  python -m sentinel.contract_builder
The JSON files are what the gateway, schema guardian and docs read; tests check they match this builder.
"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

S, I, B, N = {"type": "string"}, {"type": "integer"}, {"type": "boolean"}, {"type": "number"}
E = lambda *v: {"type": "string", "enum": list(dict.fromkeys(v))}

# ------------------------------------------------------------------ channels
CAMPAIGN_CHANNELS = ["email", "push", "sms", "in_app", "web", "kiosk", "drive_thru", "menu_board", "social", "paid_media", "direct_mail", "messaging_app"]
ORDER_CHANNELS = ["in_app", "web", "kiosk", "pos", "drive_thru", "delivery_partner", "call_center"]
CHANNEL_INFO = {
    "email": ("Email", "MVP"), "push": ("Mobile push notification", "MVP"), "sms": ("SMS / text message", "MVP"),
    "in_app": ("Message or banner inside the mobile app", "MVP"), "web": ("On-site web banner or pop-up", "later"),
    "kiosk": ("Self-order kiosk screen in the restaurant", "MVP"), "drive_thru": ("Drive-thru order-point or pay-window screen", "later"),
    "menu_board": ("Digital menu board", "later"), "social": ("Paid social ad", "later"), "paid_media": ("Display, video, audio, connected TV, search", "later"),
    "direct_mail": ("Postcard, letter or coupon book", "later"), "messaging_app": ("WhatsApp, RCS or Messenger", "later"),
}

LOCALES = ["en-US", "en-CA", "fr-CA", "es-US"]
FAIL = {
    "push": ["token_invalid", "token_expired", "device_unregistered", "payload_too_large", "provider_rate_limited", "notifications_disabled", "ttl_expired", "unknown"],
    "sms": ["invalid_number", "landline", "carrier_block", "opted_out", "queue_overflow", "spam_filtered", "unreachable", "unknown"],
    "messaging_app": ["not_on_platform", "template_rejected", "window_closed", "provider_rate_limited", "unreachable", "unknown"],
    "direct_mail": ["address_invalid", "undeliverable", "returned_to_sender", "print_error", "unknown"],
}
UNSUB_METHODS = {"email": ["link", "preference_center", "provider_feedback_loop", "customer_service"], "push": ["os_settings", "preference_center", "customer_service"],
                 "sms": ["reply_stop", "preference_center", "customer_service"], "in_app": ["preference_center", "os_settings"],
                 "messaging_app": ["reply_stop", "block", "customer_service"], "direct_mail": ["customer_service", "preference_center"]}

# ------------------------------------------------------------------ attribute dictionary
ATTR = {
    "campaign_id": S, "message_id": S, "variant_id": S, "audience_id": S, "journey_id": S, "template_id": S, "offer_id": S,
    "locale": E(*LOCALES), "app_version": S, "device_id": S,
    # email
    "email_type": E("promotional", "transactional", "triggered", "lifecycle"), "subject_template_id": S, "is_machine_open": B, "link_id": S,
    "bounce_type": E("hard", "soft", "block", "technical", "undetermined"),
    "bounce_reason": E("invalid_address", "mailbox_full", "dns_failure", "content_blocked", "policy_block", "rate_limited", "provider_error", "unknown"),
    "complaint_type": E("abuse", "fraud", "virus", "not_spam", "other"),
    # push
    "push_platform": E("ios", "android", "web"), "push_provider": E("apns", "fcm", "web_push"), "push_type": E("promotional", "transactional", "silent"),
    "push_priority": E("normal", "high"), "notification_permission": E("granted", "denied", "not_determined", "provisional"),
    # sms
    "sms_type": E("promotional", "transactional", "otp"), "sender_type": E("short_code", "toll_free", "long_code", "alphanumeric"),
    "segments_count": I, "message_encoding": E("gsm7", "ucs2"), "carrier_status": E("delivered", "undelivered", "unknown", "filtered"),
    "reply_keyword": E("STOP", "START", "HELP", "YES", "NO", "OTHER"),
    # in app / web / in-restaurant
    "placement": E("home_banner", "offers_tab", "checkout_upsell", "order_confirmation", "splash", "inbox", "story_card", "hero_banner", "popup", "exit_intent", "footer", "offer_page"),
    "message_format": E("banner", "modal", "card", "full_screen", "inbox_item", "tooltip"),
    "display_trigger": E("app_open", "screen_view", "event_trigger", "scheduled", "location", "idle", "item_added", "checkout_started", "loyalty_scan",
                         "vehicle_detected", "loyalty_identified", "order_total_shown"),
    "dismiss_method": E("close_button", "swipe", "back_button", "auto_timeout", "cta_tap", "clear_all", "system", "click_outside", "cta_click", "timeout"),
    "dwell_ms": I, "store_id": S, "kiosk_id": S, "screen_id": S, "lane": I,
    "screen_zone": E("attract_loop", "menu_upsell", "checkout_upsell", "payment_wait", "order_confirmation"),
    "display_surface": E("menu_board", "order_point_screen", "pay_window_screen", "pickup_window_screen"),
    "daypart": E("breakfast", "lunch", "snack", "dinner", "late_night"),
    # paid and offline
    "platform": E("facebook", "instagram", "tiktok", "snapchat", "x", "youtube", "pinterest", "reddit", "other"),
    "ad_format": E("image", "video", "carousel", "story", "collection"), "ad_id": S, "creative_id": S, "placement_id": S,
    "media_type": E("display", "video", "audio", "connected_tv", "search", "native", "digital_out_of_home"),
    "mail_type": E("postcard", "letter", "catalog", "coupon_book"),
    "postal_status": E("printed", "mailed", "in_transit", "delivered", "returned_to_sender", "undeliverable"),
    "redemption_code_type": E("qr", "barcode", "promo_code"),
    "messaging_provider": E("whatsapp", "rcs", "messenger"), "template_category": E("marketing", "utility", "authentication", "service"),
    "read_status": E("sent", "delivered", "read", "failed"),
    # event level
    "failure_reason": E(*[v for l in FAIL.values() for v in l], "provider_error", "timeout", "rate_limited", "content_rejected", "template_error"),
    "unsubscribe_method": E(*[v for l in UNSUB_METHODS.values() for v in l]),
    "unsubscribe_scope": E("this_campaign", "this_channel", "all_marketing"),
    "suppression_reason": E("no_consent", "consent_withdrawn", "unsubscribed", "frequency_cap", "quiet_hours", "channel_unavailable", "invalid_contact",
                            "duplicate_message", "control_group", "dsar_erasure", "region_policy_block", "trust_gate_blocked", "campaign_paused",
                            "audience_removed", "previous_hard_bounce", "do_not_contact"),
    "assignment_reason": E("rule", "manual", "lookalike", "journey_entry", "reactivation"), "is_control": B,
    "delivery_latency_ms": I, "cta_id": S,
    "destination_type": E("offer_detail", "menu", "order", "home", "external_url", "app_store"),
    "discount_type": E("percent", "amount", "free_item", "bogo", "points_multiplier"), "discount_amount": N, "order_id": S,
    "expiry_reason": E("time_elapsed", "limit_reached", "campaign_ended", "customer_ineligible"),
    "removal_reason": E("customer_removed", "replaced_by_newer", "ineligible", "fraud_review"),
    "attributed_channel": E(*CAMPAIGN_CHANNELS),
}

# Channel-specific attributes: which attributes may appear for each channel, which are mandatory, and value restrictions.
CHANNEL_ATTRS = {
    "email": ["email_type", "template_id", "subject_template_id", "is_machine_open", "link_id", "bounce_type", "bounce_reason", "complaint_type"],
    "push": ["push_platform", "push_provider", "push_type", "push_priority", "notification_permission", "template_id", "failure_reason", "dismiss_method"],
    "sms": ["sms_type", "sender_type", "segments_count", "message_encoding", "template_id", "carrier_status", "failure_reason", "reply_keyword"],
    "in_app": ["placement", "message_format", "display_trigger", "dismiss_method", "dwell_ms", "template_id"],
    "web": ["placement", "dismiss_method", "dwell_ms", "template_id"],
    "kiosk": ["store_id", "kiosk_id", "screen_zone", "display_trigger", "dwell_ms"],
    "drive_thru": ["store_id", "lane", "display_surface", "display_trigger", "dwell_ms"],
    "menu_board": ["store_id", "screen_id", "daypart", "dwell_ms"],
    "social": ["platform", "ad_format", "ad_id", "creative_id"],
    "paid_media": ["media_type", "creative_id", "placement_id"],
    "direct_mail": ["mail_type", "postal_status", "redemption_code_type", "failure_reason"],
    "messaging_app": ["messaging_provider", "template_category", "read_status", "failure_reason", "reply_keyword", "template_id"],
}
CHANNEL_REQ = {"push": ["push_platform"], "kiosk": ["store_id", "kiosk_id"], "drive_thru": ["store_id"], "menu_board": ["store_id", "screen_id"],
               "social": ["platform"], "paid_media": ["media_type"], "direct_mail": ["mail_type"], "messaging_app": ["messaging_provider"]}
CHANNEL_VALUES = {
    "push": {"failure_reason": FAIL["push"], "dismiss_method": ["swipe", "clear_all", "timeout", "system"], "unsubscribe_method": UNSUB_METHODS["push"]},
    "sms": {"failure_reason": FAIL["sms"], "unsubscribe_method": UNSUB_METHODS["sms"]},
    "messaging_app": {"failure_reason": FAIL["messaging_app"], "unsubscribe_method": UNSUB_METHODS["messaging_app"], "reply_keyword": ["STOP", "START", "HELP", "YES", "NO", "OTHER"]},
    "direct_mail": {"failure_reason": FAIL["direct_mail"], "unsubscribe_method": UNSUB_METHODS["direct_mail"]},
    "email": {"unsubscribe_method": UNSUB_METHODS["email"]},
    "in_app": {"dismiss_method": ["close_button", "swipe", "back_button", "auto_timeout", "cta_tap"], "unsubscribe_method": UNSUB_METHODS["in_app"],
               "placement": ["home_banner", "offers_tab", "checkout_upsell", "order_confirmation", "splash", "inbox", "story_card"],
               "display_trigger": ["app_open", "screen_view", "event_trigger", "scheduled", "location"]},
    "web": {"dismiss_method": ["close_button", "click_outside", "auto_timeout", "cta_click"], "placement": ["hero_banner", "popup", "exit_intent", "footer", "offer_page"]},
    "kiosk": {"display_trigger": ["idle", "item_added", "checkout_started", "loyalty_scan"]},
    "drive_thru": {"display_trigger": ["vehicle_detected", "loyalty_identified", "item_added", "order_total_shown"]},
}
# attributes that only make sense for certain events (everything else applies to every message event of the channel)
M = lambda *s: {f"campaign_message_{x}" for x in s}
APPLIES = {
    "is_machine_open": M("opened"), "link_id": M("clicked"), "bounce_type": M("failed"), "bounce_reason": M("failed"), "failure_reason": M("failed"),
    "complaint_type": M("complaint"), "reply_keyword": M("replied"), "dismiss_method": M("dismissed"), "carrier_status": M("delivered", "failed"),
    "read_status": M("delivered", "opened", "failed"), "postal_status": M("sent", "delivered", "failed"),
}
# extra required attributes for one event on one channel
EVENT_CHANNEL_REQ = {("campaign_message_failed", "email"): ["bounce_type"], ("campaign_message_failed", "push"): ["failure_reason"],
                     ("campaign_message_failed", "sms"): ["failure_reason"], ("campaign_message_failed", "messaging_app"): ["failure_reason"],
                     ("campaign_message_failed", "direct_mail"): ["failure_reason"], ("campaign_message_clicked", "email"): ["link_id"],
                     ("campaign_message_replied", "sms"): ["reply_keyword"], ("campaign_message_replied", "messaging_app"): ["reply_keyword"]}

ALL = CAMPAIGN_CHANNELS
# event_type -> (family, description, source, channels, extra properties, extra required, message_id required?)
EVENTS = {
    "campaign_audience_assigned": ("targeting", "Customer entered the campaign audience, or its control group", "campaign_platform", ALL,
                                   ["assignment_reason", "is_control"], ["audience_id"], False),
    "campaign_message_suppressed": ("delivery", "Message deliberately not sent (consent, frequency cap, quiet hours, control group, trust gate...)", "campaign_platform", ALL,
                                    ["suppression_reason"], ["suppression_reason"], False),
    "campaign_message_sent": ("delivery", "Message handed to the channel provider", "campaign_platform", ["email", "push", "sms", "in_app", "messaging_app", "direct_mail"], [], [], True),
    "campaign_message_delivered": ("delivery", "Provider confirmed delivery, or the impression was served on a screen or ad", "campaign_platform", ALL, ["delivery_latency_ms"], [], True),
    "campaign_message_failed": ("delivery", "Delivery failed (bounce, invalid token, carrier rejection, undeliverable mail)", "campaign_platform",
                                ["email", "push", "sms", "messaging_app", "direct_mail"], [], [], True),
    "campaign_message_opened": ("engagement", "Customer opened or read the message", "campaign_platform", ["email", "push", "messaging_app"], [], [], True),
    "campaign_message_clicked": ("engagement", "Customer clicked, tapped or scanned a link or call to action", "campaign_platform",
                                 ["email", "push", "sms", "in_app", "web", "kiosk", "social", "paid_media", "direct_mail", "messaging_app"], ["cta_id", "destination_type"], [], True),
    "campaign_message_dismissed": ("engagement", "Customer dismissed the message without acting", "campaign_platform", ["push", "in_app", "web"], [], [], True),
    "campaign_message_unsubscribed": ("preference", "Customer opted out through the message or a channel control", "campaign_platform",
                                      ["email", "push", "sms", "in_app", "messaging_app", "direct_mail"], ["unsubscribe_method", "unsubscribe_scope"],
                                      ["unsubscribe_method", "unsubscribe_scope"], False),
    "campaign_message_complaint": ("preference", "Customer reported the message as spam or unwanted", "campaign_platform", ["email", "sms", "messaging_app"], [], [], True),
    "campaign_message_replied": ("engagement", "Customer replied (including STOP or HELP keywords)", "campaign_platform", ["email", "sms", "messaging_app"], [], [], True),
    "offer_viewed": ("offer", "Offer was shown to the customer (an impression)", "mobile_app, campaign_platform", ALL, [], [], False),
    "offer_clicked": ("offer", "Customer opened the offer details", "mobile_app, campaign_platform", ["email", "push", "sms", "in_app", "web", "kiosk", "social", "paid_media", "direct_mail", "messaging_app"], [], [], False),
    "offer_activated": ("offer", "Customer claimed or activated the offer", "mobile_app, campaign_platform", ["email", "push", "sms", "in_app", "web", "kiosk", "drive_thru", "messaging_app", "direct_mail"], [], [], False),
    "offer_redeemed": ("offer", "Offer was applied to an order", "mobile_app, pos", None, ["order_id", "discount_type", "discount_amount"], ["order_id", "discount_type", "discount_amount"], False),
    "offer_expired": ("offer", "Offer ended without redemption (system event)", "campaign_platform", ALL, ["expiry_reason"], ["expiry_reason"], False),
    "offer_removed": ("offer", "Customer or the system removed the offer from the wallet", "mobile_app, campaign_platform", ["in_app", "web", "kiosk"], ["removal_reason"], ["removal_reason"], False),
}
SUPPRESSION_REASONS = ATTR["suppression_reason"]["enum"]
APPLIES_TO_ALL = lambda a, ev: a not in APPLIES or ev in APPLIES[a]


def campaign_schema(ev: str) -> dict:
    fam, desc, src, chans, extra, extra_req, msg_req = EVENTS[ev]
    chans = chans or ORDER_CHANNELS
    props = {"campaign_id": ATTR["campaign_id"], "channel": E(*chans), "message_id": S, "variant_id": S, "audience_id": S, "journey_id": S, "locale": ATTR["locale"], "offer_id": S,
             "app_version": S, "device_id": S}
    for a in extra:
        props[a] = ATTR[a]
    req = ["campaign_id", "channel"] + (["message_id"] if msg_req else []) + [r for r in extra_req if r not in ("campaign_id", "channel")]
    if ev.startswith("offer_"):
        req = ["offer_id", "campaign_id", "channel"] + [r for r in extra_req]
    rules, used = {}, set()
    if ev != "offer_redeemed":
        for ch in chans:
            allowed = [a for a in CHANNEL_ATTRS[ch] if APPLIES_TO_ALL(a, ev)]
            required = [a for a in CHANNEL_REQ.get(ch, []) if APPLIES_TO_ALL(a, ev)] + EVENT_CHANNEL_REQ.get((ev, ch), [])
            values = {a: v for a, v in CHANNEL_VALUES.get(ch, {}).items() if a in allowed or a in extra}
            rules[ch] = dict(required=sorted(set(required)), allowed=sorted(set(allowed) | set(required)), values=values)
            used |= set(allowed) | set(required)
    for a in sorted(used):
        props.setdefault(a, ATTR[a])
    # an event's own attribute may also be channel-restricted (e.g. unsubscribe_method)
    if ev in ("campaign_message_unsubscribed",):
        for ch in chans:
            rules[ch]["allowed"] = sorted(set(rules[ch]["allowed"]) | {"unsubscribe_method", "unsubscribe_scope"})
    props["offer_id"] = S
    out = {"required": list(dict.fromkeys(req)), "properties": props}
    if rules:
        out["channel_rules"] = rules
    return out


def build() -> dict:
    events = {et: campaign_schema(et) for et in EVENTS}
    events["order_completed"] = {
        "required": ["order_id", "order_total", "currency", "store_id", "channel", "app_version", "device_id"],
        "properties": {"order_id": S, "order_total": N, "currency": E("USD", "CAD"), "store_id": S, "channel": E(*ORDER_CHANNELS), "offer_id": S,
                       "campaign_id": S, "message_id": S, "attributed_channel": ATTR["attributed_channel"], "items_count": I, "app_version": S, "device_id": S}}
    events["loyalty_points_credited"] = {"required": ["order_id", "points", "ledger_id"],
                                         "properties": {"order_id": S, "points": I, "ledger_id": S, "tier": S}}
    meta = {et: dict(family=v[0], description=v[1], source=v[2], channels=v[3] or ORDER_CHANNELS) for et, v in EVENTS.items()}
    meta["order_completed"] = dict(family="purchase", description="A completed order", source="mobile_app / pos", channels=ORDER_CHANNELS)
    meta["loyalty_points_credited"] = dict(family="loyalty", description="Points credited for an order", source="loyalty_platform", channels=[])
    return {
        "contract_version": 2,
        "description": "Event contracts for the campaign -> offer -> order -> loyalty journey. Envelope: event_id, event_type, ts, user_id, region, schema_version, payload.",
        "event_id": {"format": "16 decimal digits, first digit 1-9, sent as a JSON STRING (a JSON number can lose precision above 2^53), stored as BIGINT",
                     "layout": "9 digits = 100,000,000 + seconds since 2026-01-01 UTC, then 7 digits random or shard(3)+counter(4)"},
        "envelope_required": ["event_id", "event_type", "ts", "user_id"],
        "sources": {"mobile_app": {"trusted_amounts": False}, "pos": {"trusted_amounts": True}, "loyalty_platform": {"trusted_amounts": True},
                    "campaign_platform": {"trusted_amounts": False}},
        "channels": {c: dict(description=CHANNEL_INFO[c][0], phase=CHANNEL_INFO[c][1], attributes=CHANNEL_ATTRS[c], required=CHANNEL_REQ.get(c, []),
                             values=CHANNEL_VALUES.get(c, {})) for c in CAMPAIGN_CHANNELS},
        "order_channels": ORDER_CHANNELS,
        "event_meta": meta,
        "events": events,
        "loyalty_rule": {"points_per_currency_unit": 1},
    }


def examples() -> list:
    """One valid example per channel (and a few events), used by the docs and checked against the contract by the tests."""
    c = dict(campaign_id="CMP-HOLIDAY-26", variant_id="A", locale="en-US")
    X = lambda et, ch, **kw: dict(event_type=et, payload=dict(channel=ch, **c, **kw))
    return [
        X("campaign_message_sent", "email", message_id="M-E-1", email_type="promotional", template_id="T-WINBACK-01", subject_template_id="S-12"),
        X("campaign_message_failed", "email", message_id="M-E-2", bounce_type="hard", bounce_reason="invalid_address"),
        X("campaign_message_opened", "email", message_id="M-E-1", is_machine_open=False),
        X("campaign_message_clicked", "email", message_id="M-E-1", link_id="L-OFFER-1", destination_type="offer_detail"),
        X("campaign_message_delivered", "push", message_id="M-P-1", push_platform="ios", push_provider="apns", push_type="promotional", push_priority="high", delivery_latency_ms=820),
        X("campaign_message_failed", "push", message_id="M-P-2", push_platform="android", push_provider="fcm", failure_reason="token_expired"),
        X("campaign_message_dismissed", "push", message_id="M-P-1", push_platform="ios", dismiss_method="swipe"),
        X("campaign_message_sent", "sms", message_id="M-S-1", sms_type="promotional", sender_type="short_code", segments_count=1, message_encoding="gsm7"),
        X("campaign_message_replied", "sms", message_id="M-S-1", reply_keyword="STOP"),
        X("campaign_message_unsubscribed", "sms", message_id="M-S-1", unsubscribe_method="reply_stop", unsubscribe_scope="all_marketing"),
        X("campaign_message_suppressed", "sms", suppression_reason="no_consent"),
        X("campaign_message_delivered", "in_app", message_id="M-A-1", placement="home_banner", message_format="banner", display_trigger="app_open", app_version="5.1.0", device_id="dev-c001"),
        X("campaign_message_dismissed", "in_app", message_id="M-A-1", dismiss_method="close_button", dwell_ms=2300),
        X("campaign_message_clicked", "web", message_id="M-W-1", placement="popup", cta_id="CTA-ACTIVATE"),
        X("campaign_message_delivered", "kiosk", message_id="M-K-1", store_id="S077", kiosk_id="K-3", screen_zone="checkout_upsell", display_trigger="item_added"),
        X("campaign_message_delivered", "drive_thru", message_id="M-D-1", store_id="S077", lane=1, display_surface="order_point_screen", display_trigger="loyalty_identified"),
        X("campaign_message_delivered", "menu_board", message_id="M-M-1", store_id="S077", screen_id="MB-2", daypart="breakfast"),
        X("campaign_message_clicked", "social", message_id="M-SO-1", platform="instagram", ad_format="story", ad_id="AD-77", creative_id="CR-5"),
        X("campaign_message_delivered", "paid_media", message_id="M-PM-1", media_type="connected_tv", creative_id="CR-9", placement_id="PL-3"),
        X("campaign_message_failed", "direct_mail", message_id="M-DM-1", mail_type="postcard", postal_status="returned_to_sender", failure_reason="returned_to_sender"),
        X("campaign_message_opened", "messaging_app", message_id="M-MA-1", messaging_provider="whatsapp", template_category="marketing", read_status="read"),
        X("campaign_audience_assigned", "email", audience_id="AUD-LAPSED", assignment_reason="rule", is_control=False),
        dict(event_type="offer_redeemed", payload=dict(offer_id="OFF-BUNDLE", campaign_id="CMP-HOLIDAY-26", channel="kiosk", order_id="O-1001", discount_type="percent", discount_amount=2.5)),
        dict(event_type="offer_expired", payload=dict(offer_id="OFF-BUNDLE", campaign_id="CMP-HOLIDAY-26", channel="email", expiry_reason="time_elapsed")),
    ]


def write():
    (ROOT / "contracts").mkdir(exist_ok=True)
    (ROOT / "contracts" / "events.json").write_text(json.dumps(build(), indent=1) + "\n")
    (ROOT / "contracts" / "examples.json").write_text(json.dumps(examples(), indent=1) + "\n")


if __name__ == "__main__":
    write()
    b = build()
    print("wrote contracts/events.json:", len(b["events"]), "event types,", len(b["channels"]), "campaign channels")
