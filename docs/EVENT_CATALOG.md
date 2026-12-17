# Event catalogue

_Generated from `contracts/events.json` by `python -m sentinel.catalog`. Edit `sentinel/contract_builder.py`, then regenerate both._

**19 event types**, **12 campaign channels**, one common envelope, one 16-digit numeric event id.

## 1. Event id

| Rule | Value |
|---|---|
| Format | Exactly **16 decimal digits**, first digit 1-9 (`^[1-9][0-9]{15}$`) |
| On the wire | A JSON **string**, never a JSON number |
| In the database | `BIGINT` (a 64-bit integer holds 19 digits) |
| Layout | 9 digits = `100,000,000 + seconds since 2026-01-01 UTC`, then 7 digits (random, or `shard(3) + counter(4)`) |
| Valid until | about 2054 |

**Why a string.** A 16-digit number can be larger than 2^53 (9,007,199,254,740,991), the biggest integer a JavaScript number (and many JSON tools) keeps exactly. `9999999999999999` sent as a JSON number is read back as `10000000000000000`.

**Collisions.** Ids are created at the source with no coordination, so uniqueness is statistical. The gateway treats a repeated id as an idempotent *replay* only if the content is identical; a repeated id with *different* content is rejected with HTTP 409 and reported, never silently dropped.

| Random ids created in the same second | Chance that two collide |
|---|---|
| 100 | 0.05% |
| 1,000 | 4.87% |
| 3,000 | 36.23% |
| 10,000 | 99.33% |

Above a few hundred events per second per generator, use the sharded form (`shard` 0-999 per generator instance, `counter` 0-9999 per second), which cannot collide while each shard number is used by one generator.

## 2. Envelope (all events)

| Field | Meaning |
|---|---|
| `event_id` | 16-digit numeric string (above) |
| `event_type` | One of the types in section 3 |
| `ts` | When it happened at the source (UTC) |
| `user_id` | Pseudonymous customer id (required; a missing id is quarantined) |
| `region` | `US` or `CA`; selects the consent policy |
| `schema_version` | Contract version |
| `payload` | Event-specific attributes, validated against the registered schema |

## 3. Event types

### Targeting: Who is in the campaign

| Event type | Meaning | Emitted by | Channels | Required attributes |
|---|---|---|---|---|
| `campaign_audience_assigned` | Customer entered the campaign audience, or its control group | campaign_platform | `email`, `push`, `sms`, `in_app`, `web`, `kiosk`, `drive_thru`, `menu_board`, `social`, `paid_media`, `direct_mail`, `messaging_app` | `campaign_id`, `channel`, `audience_id` |

### Delivery: Did the message reach the channel and the customer

| Event type | Meaning | Emitted by | Channels | Required attributes |
|---|---|---|---|---|
| `campaign_message_suppressed` | Message deliberately not sent (consent, frequency cap, quiet hours, control group, trust gate...) | campaign_platform | `email`, `push`, `sms`, `in_app`, `web`, `kiosk`, `drive_thru`, `menu_board`, `social`, `paid_media`, `direct_mail`, `messaging_app` | `campaign_id`, `channel`, `suppression_reason` |
| `campaign_message_sent` | Message handed to the channel provider | campaign_platform | `email`, `push`, `sms`, `in_app`, `messaging_app`, `direct_mail` | `campaign_id`, `channel`, `message_id` |
| `campaign_message_delivered` | Provider confirmed delivery, or the impression was served on a screen or ad | campaign_platform | `email`, `push`, `sms`, `in_app`, `web`, `kiosk`, `drive_thru`, `menu_board`, `social`, `paid_media`, `direct_mail`, `messaging_app` | `campaign_id`, `channel`, `message_id` |
| `campaign_message_failed` | Delivery failed (bounce, invalid token, carrier rejection, undeliverable mail) | campaign_platform | `email`, `push`, `sms`, `messaging_app`, `direct_mail` | `campaign_id`, `channel`, `message_id` |

### Engagement: What the customer did with it

| Event type | Meaning | Emitted by | Channels | Required attributes |
|---|---|---|---|---|
| `campaign_message_opened` | Customer opened or read the message | campaign_platform | `email`, `push`, `messaging_app` | `campaign_id`, `channel`, `message_id` |
| `campaign_message_clicked` | Customer clicked, tapped or scanned a link or call to action | campaign_platform | `email`, `push`, `sms`, `in_app`, `web`, `kiosk`, `social`, `paid_media`, `direct_mail`, `messaging_app` | `campaign_id`, `channel`, `message_id` |
| `campaign_message_dismissed` | Customer dismissed the message without acting | campaign_platform | `push`, `in_app`, `web` | `campaign_id`, `channel`, `message_id` |
| `campaign_message_replied` | Customer replied (including STOP or HELP keywords) | campaign_platform | `email`, `sms`, `messaging_app` | `campaign_id`, `channel`, `message_id` |

### Preference: Opt-outs and complaints (compliance-critical)

| Event type | Meaning | Emitted by | Channels | Required attributes |
|---|---|---|---|---|
| `campaign_message_unsubscribed` | Customer opted out through the message or a channel control | campaign_platform | `email`, `push`, `sms`, `in_app`, `messaging_app`, `direct_mail` | `campaign_id`, `channel`, `unsubscribe_method`, `unsubscribe_scope` |
| `campaign_message_complaint` | Customer reported the message as spam or unwanted | campaign_platform | `email`, `sms`, `messaging_app` | `campaign_id`, `channel`, `message_id` |

### Offer: The offer's own lifecycle

| Event type | Meaning | Emitted by | Channels | Required attributes |
|---|---|---|---|---|
| `offer_viewed` | Offer was shown to the customer (an impression) | mobile_app, campaign_platform | `email`, `push`, `sms`, `in_app`, `web`, `kiosk`, `drive_thru`, `menu_board`, `social`, `paid_media`, `direct_mail`, `messaging_app` | `offer_id`, `campaign_id`, `channel` |
| `offer_clicked` | Customer opened the offer details | mobile_app, campaign_platform | `email`, `push`, `sms`, `in_app`, `web`, `kiosk`, `social`, `paid_media`, `direct_mail`, `messaging_app` | `offer_id`, `campaign_id`, `channel` |
| `offer_activated` | Customer claimed or activated the offer | mobile_app, campaign_platform | `email`, `push`, `sms`, `in_app`, `web`, `kiosk`, `drive_thru`, `messaging_app`, `direct_mail` | `offer_id`, `campaign_id`, `channel` |
| `offer_redeemed` | Offer was applied to an order | mobile_app, pos | `in_app`, `web`, `kiosk`, `pos`, `drive_thru`, `delivery_partner`, `call_center` | `offer_id`, `campaign_id`, `channel`, `order_id`, `discount_type`, `discount_amount` |
| `offer_expired` | Offer ended without redemption (system event) | campaign_platform | `email`, `push`, `sms`, `in_app`, `web`, `kiosk`, `drive_thru`, `menu_board`, `social`, `paid_media`, `direct_mail`, `messaging_app` | `offer_id`, `campaign_id`, `channel`, `expiry_reason` |
| `offer_removed` | Customer or the system removed the offer from the wallet | mobile_app, campaign_platform | `in_app`, `web`, `kiosk` | `offer_id`, `campaign_id`, `channel`, `removal_reason` |

### Purchase: Conversion

| Event type | Meaning | Emitted by | Channels | Required attributes |
|---|---|---|---|---|
| `order_completed` | A completed order | mobile_app / pos | `in_app`, `web`, `kiosk`, `pos`, `drive_thru`, `delivery_partner`, `call_center` | `order_id`, `order_total`, `currency`, `store_id`, `channel`, `app_version`, `device_id` |

### Loyalty: Points

| Event type | Meaning | Emitted by | Channels | Required attributes |
|---|---|---|---|---|
| `loyalty_points_credited` | Points credited for an order | loyalty_platform | n/a | `order_id`, `points`, `ledger_id` |

## 4. Channels

`channel` is a required attribute of every campaign and offer event. It says where the customer was reached.

| Channel | Description | Phase | Events that can occur on it |
|---|---|---|---|
| `email` | Email | MVP | 14: audience_assigned, suppressed, sent, delivered, failed, opened, clicked, replied, unsubscribed, complaint, offer_viewed, offer_clicked, offer_activated, offer_expired |
| `push` | Mobile push notification | MVP | 13: audience_assigned, suppressed, sent, delivered, failed, opened, clicked, dismissed, unsubscribed, offer_viewed, offer_clicked, offer_activated, offer_expired |
| `sms` | SMS / text message | MVP | 13: audience_assigned, suppressed, sent, delivered, failed, clicked, replied, unsubscribed, complaint, offer_viewed, offer_clicked, offer_activated, offer_expired |
| `in_app` | Message or banner inside the mobile app | MVP | 13: audience_assigned, suppressed, sent, delivered, clicked, dismissed, unsubscribed, offer_viewed, offer_clicked, offer_activated, offer_redeemed, offer_expired, offer_removed |
| `web` | On-site web banner or pop-up | later | 11: audience_assigned, suppressed, delivered, clicked, dismissed, offer_viewed, offer_clicked, offer_activated, offer_redeemed, offer_expired, offer_removed |
| `kiosk` | Self-order kiosk screen in the restaurant | MVP | 10: audience_assigned, suppressed, delivered, clicked, offer_viewed, offer_clicked, offer_activated, offer_redeemed, offer_expired, offer_removed |
| `drive_thru` | Drive-thru order-point or pay-window screen | later | 7: audience_assigned, suppressed, delivered, offer_viewed, offer_activated, offer_redeemed, offer_expired |
| `menu_board` | Digital menu board | later | 5: audience_assigned, suppressed, delivered, offer_viewed, offer_expired |
| `social` | Paid social ad | later | 7: audience_assigned, suppressed, delivered, clicked, offer_viewed, offer_clicked, offer_expired |
| `paid_media` | Display, video, audio, connected TV, search | later | 7: audience_assigned, suppressed, delivered, clicked, offer_viewed, offer_clicked, offer_expired |
| `direct_mail` | Postcard, letter or coupon book | later | 11: audience_assigned, suppressed, sent, delivered, failed, clicked, unsubscribed, offer_viewed, offer_clicked, offer_activated, offer_expired |
| `messaging_app` | WhatsApp, RCS or Messenger | later | 14: audience_assigned, suppressed, sent, delivered, failed, opened, clicked, replied, unsubscribed, complaint, offer_viewed, offer_clicked, offer_activated, offer_expired |

Ordering channels (`order_completed.channel`, `offer_redeemed.channel`): `in_app`, `web`, `kiosk`, `pos`, `drive_thru`, `delivery_partner`, `call_center`.
`order_completed` may also carry `campaign_id`, `message_id` and `attributed_channel` (a campaign channel) for last-touch attribution.

### Applicability: which events can occur on which channel

| Event | email | push | sms | in_app | web | kiosk | drive_thru | menu_board | social | paid_media | direct_mail | messaging_app |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| `campaign_audience_assigned` | x | x | x | x | x | x | x | x | x | x | x | x |
| `campaign_message_suppressed` | x | x | x | x | x | x | x | x | x | x | x | x |
| `campaign_message_sent` | x | x | x | x |  |  |  |  |  |  | x | x |
| `campaign_message_delivered` | x | x | x | x | x | x | x | x | x | x | x | x |
| `campaign_message_failed` | x | x | x |  |  |  |  |  |  |  | x | x |
| `campaign_message_opened` | x | x |  |  |  |  |  |  |  |  |  | x |
| `campaign_message_clicked` | x | x | x | x | x | x |  |  | x | x | x | x |
| `campaign_message_dismissed` |  | x |  | x | x |  |  |  |  |  |  |  |
| `campaign_message_replied` | x |  | x |  |  |  |  |  |  |  |  | x |
| `campaign_message_unsubscribed` | x | x | x | x |  |  |  |  |  |  | x | x |
| `campaign_message_complaint` | x |  | x |  |  |  |  |  |  |  |  | x |
| `offer_viewed` | x | x | x | x | x | x | x | x | x | x | x | x |
| `offer_clicked` | x | x | x | x | x | x |  |  | x | x | x | x |
| `offer_activated` | x | x | x | x | x | x | x |  |  |  | x | x |
| `offer_redeemed` |  |  |  | x | x | x | x |  |  |  |  |  |
| `offer_expired` | x | x | x | x | x | x | x | x | x | x | x | x |
| `offer_removed` |  |  |  | x | x | x |  |  |  |  |  |  |

For screen and paid channels (`web`, `kiosk`, `drive_thru`, `menu_board`, `social`, `paid_media`) `delivered` means *the impression was served*, and `clicked` means a tap, click or scan.

## 5. Attributes and values per channel

Only the attributes listed for a channel are accepted on that channel's events. An attribute that belongs to a different channel is rejected as `CHANNEL_MISMATCH`; a value outside the channel's list is an `ENUM_VIOLATION`; a missing mandatory attribute is `MISSING_REQUIRED`.

### `email`: Email

| Attribute | Values | Used on | Mandatory on |
|---|---|---|---|
| `email_type` | `promotional`, `transactional`, `triggered`, `lifecycle` | all |  |
| `template_id` | (string) | all |  |
| `subject_template_id` | (string) | all |  |
| `is_machine_open` | (boolean) | opened |  |
| `link_id` | (string) | clicked | clicked |
| `bounce_type` | `hard`, `soft`, `block`, `technical`, `undetermined` | failed | failed |
| `bounce_reason` | `invalid_address`, `mailbox_full`, `dns_failure`, `content_blocked`, `policy_block`, `rate_limited`, `provider_error`, `unknown` | failed |  |
| `complaint_type` | `abuse`, `fraud`, `virus`, `not_spam`, `other` | complaint |  |

### `push`: Mobile push notification

| Attribute | Values | Used on | Mandatory on |
|---|---|---|---|
| `push_platform` | `ios`, `android`, `web` | all | all |
| `push_provider` | `apns`, `fcm`, `web_push` | all |  |
| `push_type` | `promotional`, `transactional`, `silent` | all |  |
| `push_priority` | `normal`, `high` | all |  |
| `notification_permission` | `granted`, `denied`, `not_determined`, `provisional` | all |  |
| `template_id` | (string) | all |  |
| `failure_reason` | `token_invalid`, `token_expired`, `device_unregistered`, `payload_too_large`, `provider_rate_limited`, `notifications_disabled`, `ttl_expired`, `unknown` | failed | failed |
| `dismiss_method` | `swipe`, `clear_all`, `timeout`, `system` | dismissed |  |

### `sms`: SMS / text message

| Attribute | Values | Used on | Mandatory on |
|---|---|---|---|
| `sms_type` | `promotional`, `transactional`, `otp` | all |  |
| `sender_type` | `short_code`, `toll_free`, `long_code`, `alphanumeric` | all |  |
| `segments_count` | (integer) | all |  |
| `message_encoding` | `gsm7`, `ucs2` | all |  |
| `template_id` | (string) | all |  |
| `carrier_status` | `delivered`, `undelivered`, `unknown`, `filtered` | delivered, failed |  |
| `failure_reason` | `invalid_number`, `landline`, `carrier_block`, `opted_out`, `queue_overflow`, `spam_filtered`, `unreachable`, `unknown` | failed | failed |
| `reply_keyword` | `STOP`, `START`, `HELP`, `YES`, `NO`, `OTHER` | replied | replied |

### `in_app`: Message or banner inside the mobile app

| Attribute | Values | Used on | Mandatory on |
|---|---|---|---|
| `placement` | `home_banner`, `offers_tab`, `checkout_upsell`, `order_confirmation`, `splash`, `inbox`, `story_card` | audience_assigned, suppressed, sent, delivered, clicked, dismissed, unsubscribed, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed |  |
| `message_format` | `banner`, `modal`, `card`, `full_screen`, `inbox_item`, `tooltip` | audience_assigned, suppressed, sent, delivered, clicked, dismissed, unsubscribed, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed |  |
| `display_trigger` | `app_open`, `screen_view`, `event_trigger`, `scheduled`, `location` | audience_assigned, suppressed, sent, delivered, clicked, dismissed, unsubscribed, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed |  |
| `dismiss_method` | `close_button`, `swipe`, `back_button`, `auto_timeout`, `cta_tap` | dismissed |  |
| `dwell_ms` | (integer) | audience_assigned, suppressed, sent, delivered, clicked, dismissed, unsubscribed, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed |  |
| `template_id` | (string) | audience_assigned, suppressed, sent, delivered, clicked, dismissed, unsubscribed, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed |  |

### `web`: On-site web banner or pop-up

| Attribute | Values | Used on | Mandatory on |
|---|---|---|---|
| `placement` | `hero_banner`, `popup`, `exit_intent`, `footer`, `offer_page` | audience_assigned, suppressed, delivered, clicked, dismissed, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed |  |
| `dismiss_method` | `close_button`, `click_outside`, `auto_timeout`, `cta_click` | dismissed |  |
| `dwell_ms` | (integer) | audience_assigned, suppressed, delivered, clicked, dismissed, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed |  |
| `template_id` | (string) | audience_assigned, suppressed, delivered, clicked, dismissed, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed |  |

### `kiosk`: Self-order kiosk screen in the restaurant

| Attribute | Values | Used on | Mandatory on |
|---|---|---|---|
| `store_id` | (string) | audience_assigned, suppressed, delivered, clicked, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed | audience_assigned, suppressed, delivered, clicked, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed |
| `kiosk_id` | (string) | audience_assigned, suppressed, delivered, clicked, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed | audience_assigned, suppressed, delivered, clicked, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed |
| `screen_zone` | `attract_loop`, `menu_upsell`, `checkout_upsell`, `payment_wait`, `order_confirmation` | audience_assigned, suppressed, delivered, clicked, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed |  |
| `display_trigger` | `idle`, `item_added`, `checkout_started`, `loyalty_scan` | audience_assigned, suppressed, delivered, clicked, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed |  |
| `dwell_ms` | (integer) | audience_assigned, suppressed, delivered, clicked, offer_viewed, offer_clicked, offer_activated, offer_expired, offer_removed |  |

### `drive_thru`: Drive-thru order-point or pay-window screen

| Attribute | Values | Used on | Mandatory on |
|---|---|---|---|
| `store_id` | (string) | audience_assigned, suppressed, delivered, offer_viewed, offer_activated, offer_expired | audience_assigned, suppressed, delivered, offer_viewed, offer_activated, offer_expired |
| `lane` | (integer) | audience_assigned, suppressed, delivered, offer_viewed, offer_activated, offer_expired |  |
| `display_surface` | `menu_board`, `order_point_screen`, `pay_window_screen`, `pickup_window_screen` | audience_assigned, suppressed, delivered, offer_viewed, offer_activated, offer_expired |  |
| `display_trigger` | `vehicle_detected`, `loyalty_identified`, `item_added`, `order_total_shown` | audience_assigned, suppressed, delivered, offer_viewed, offer_activated, offer_expired |  |
| `dwell_ms` | (integer) | audience_assigned, suppressed, delivered, offer_viewed, offer_activated, offer_expired |  |

### `menu_board`: Digital menu board

| Attribute | Values | Used on | Mandatory on |
|---|---|---|---|
| `store_id` | (string) | all | all |
| `screen_id` | (string) | all | all |
| `daypart` | `breakfast`, `lunch`, `snack`, `dinner`, `late_night` | all |  |
| `dwell_ms` | (integer) | all |  |

### `social`: Paid social ad

| Attribute | Values | Used on | Mandatory on |
|---|---|---|---|
| `platform` | `facebook`, `instagram`, `tiktok`, `snapchat`, `x`, `youtube`, `pinterest`, `reddit`, `other` | all | all |
| `ad_format` | `image`, `video`, `carousel`, `story`, `collection` | all |  |
| `ad_id` | (string) | all |  |
| `creative_id` | (string) | all |  |

### `paid_media`: Display, video, audio, connected TV, search

| Attribute | Values | Used on | Mandatory on |
|---|---|---|---|
| `media_type` | `display`, `video`, `audio`, `connected_tv`, `search`, `native`, `digital_out_of_home` | all | all |
| `creative_id` | (string) | all |  |
| `placement_id` | (string) | all |  |

### `direct_mail`: Postcard, letter or coupon book

| Attribute | Values | Used on | Mandatory on |
|---|---|---|---|
| `mail_type` | `postcard`, `letter`, `catalog`, `coupon_book` | all | all |
| `postal_status` | `printed`, `mailed`, `in_transit`, `delivered`, `returned_to_sender`, `undeliverable` | sent, delivered, failed |  |
| `redemption_code_type` | `qr`, `barcode`, `promo_code` | all |  |
| `failure_reason` | `address_invalid`, `undeliverable`, `returned_to_sender`, `print_error`, `unknown` | failed | failed |

### `messaging_app`: WhatsApp, RCS or Messenger

| Attribute | Values | Used on | Mandatory on |
|---|---|---|---|
| `messaging_provider` | `whatsapp`, `rcs`, `messenger` | all | all |
| `template_category` | `marketing`, `utility`, `authentication`, `service` | all |  |
| `read_status` | `sent`, `delivered`, `read`, `failed` | delivered, failed, opened |  |
| `failure_reason` | `not_on_platform`, `template_rejected`, `window_closed`, `provider_rate_limited`, `unreachable`, `unknown` | failed | failed |
| `reply_keyword` | `STOP`, `START`, `HELP`, `YES`, `NO`, `OTHER` | replied | replied |
| `template_id` | (string) | all |  |

## 6. Attributes shared by all campaign events

| Attribute | Values | Notes |
|---|---|---|
| `campaign_id` | (string) | Required |
| `message_id` | (string) | Required on message events; groups the lifecycle of one message |
| `variant_id` | (string) | A/B variant |
| `audience_id` | (string) | Audience the customer was drawn from |
| `journey_id` | (string) | Journey orchestration id |
| `locale` | `en-US`, `en-CA`, `fr-CA`, `es-US` | Language and market (matters for Canada) |
| `offer_id` | (string) | Offer being promoted |
| `app_version` | (string) | App build, when the channel is the app |
| `device_id` | (string) | Pseudonymous device id |

## 7. Event-specific attributes

| Event | Attribute | Values |
|---|---|---|
| `campaign_audience_assigned` | `assignment_reason` | `rule`, `manual`, `lookalike`, `journey_entry`, `reactivation` |
| `campaign_audience_assigned` | `is_control` | (boolean) |
| `campaign_message_suppressed` | `suppression_reason` | `no_consent`, `consent_withdrawn`, `unsubscribed`, `frequency_cap`, `quiet_hours`, `channel_unavailable`, `invalid_contact`, `duplicate_message`, `control_group`, `dsar_erasure`, `region_policy_block`, `trust_gate_blocked`, `campaign_paused`, `audience_removed`, `previous_hard_bounce`, `do_not_contact` |
| `campaign_message_delivered` | `delivery_latency_ms` | (integer) |
| `campaign_message_clicked` | `cta_id` | (string) |
| `campaign_message_clicked` | `destination_type` | `offer_detail`, `menu`, `order`, `home`, `external_url`, `app_store` |
| `campaign_message_unsubscribed` | `unsubscribe_method` | `link`, `preference_center`, `provider_feedback_loop`, `customer_service`, `os_settings`, `reply_stop`, `block` (restricted per channel, see below) |
| `campaign_message_unsubscribed` | `unsubscribe_scope` | `this_campaign`, `this_channel`, `all_marketing` |
| `offer_redeemed` | `order_id` | (string) |
| `offer_redeemed` | `discount_type` | `percent`, `amount`, `free_item`, `bogo`, `points_multiplier` |
| `offer_redeemed` | `discount_amount` | (number) |
| `offer_expired` | `expiry_reason` | `time_elapsed`, `limit_reached`, `campaign_ended`, `customer_ineligible` |
| `offer_removed` | `removal_reason` | `customer_removed`, `replaced_by_newer`, `ineligible`, `fraud_review` |

`unsubscribe_method` values per channel:

| Channel | Allowed `unsubscribe_method` |
|---|---|
| `email` | `link`, `preference_center`, `provider_feedback_loop`, `customer_service` |
| `push` | `os_settings`, `preference_center`, `customer_service` |
| `sms` | `reply_stop`, `preference_center`, `customer_service` |
| `in_app` | `preference_center`, `os_settings` |
| `messaging_app` | `reply_stop`, `block`, `customer_service` |
| `direct_mail` | `customer_service`, `preference_center` |

## 8. One valid example per channel

`campaign_message_sent` on `email`

```json
{"channel":"email","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-E-1","email_type":"promotional","template_id":"T-WINBACK-01","subject_template_id":"S-12"}
```

`campaign_message_failed` on `email`

```json
{"channel":"email","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-E-2","bounce_type":"hard","bounce_reason":"invalid_address"}
```

`campaign_message_opened` on `email`

```json
{"channel":"email","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-E-1","is_machine_open":false}
```

`campaign_message_clicked` on `email`

```json
{"channel":"email","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-E-1","link_id":"L-OFFER-1","destination_type":"offer_detail"}
```

`campaign_message_delivered` on `push`

```json
{"channel":"push","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-P-1","push_platform":"ios","push_provider":"apns","push_type":"promotional","push_priority":"high","delivery_latency_ms":820}
```

`campaign_message_failed` on `push`

```json
{"channel":"push","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-P-2","push_platform":"android","push_provider":"fcm","failure_reason":"token_expired"}
```

`campaign_message_dismissed` on `push`

```json
{"channel":"push","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-P-1","push_platform":"ios","dismiss_method":"swipe"}
```

`campaign_message_sent` on `sms`

```json
{"channel":"sms","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-S-1","sms_type":"promotional","sender_type":"short_code","segments_count":1,"message_encoding":"gsm7"}
```

`campaign_message_replied` on `sms`

```json
{"channel":"sms","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-S-1","reply_keyword":"STOP"}
```

`campaign_message_unsubscribed` on `sms`

```json
{"channel":"sms","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-S-1","unsubscribe_method":"reply_stop","unsubscribe_scope":"all_marketing"}
```

`campaign_message_suppressed` on `sms`

```json
{"channel":"sms","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","suppression_reason":"no_consent"}
```

`campaign_message_delivered` on `in_app`

```json
{"channel":"in_app","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-A-1","placement":"home_banner","message_format":"banner","display_trigger":"app_open","app_version":"5.1.0","device_id":"dev-c001"}
```

`campaign_message_dismissed` on `in_app`

```json
{"channel":"in_app","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-A-1","dismiss_method":"close_button","dwell_ms":2300}
```

`campaign_message_clicked` on `web`

```json
{"channel":"web","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-W-1","placement":"popup","cta_id":"CTA-ACTIVATE"}
```

`campaign_message_delivered` on `kiosk`

```json
{"channel":"kiosk","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-K-1","store_id":"S077","kiosk_id":"K-3","screen_zone":"checkout_upsell","display_trigger":"item_added"}
```

`campaign_message_delivered` on `drive_thru`

```json
{"channel":"drive_thru","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-D-1","store_id":"S077","lane":1,"display_surface":"order_point_screen","display_trigger":"loyalty_identified"}
```

`campaign_message_delivered` on `menu_board`

```json
{"channel":"menu_board","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-M-1","store_id":"S077","screen_id":"MB-2","daypart":"breakfast"}
```

`campaign_message_clicked` on `social`

```json
{"channel":"social","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-SO-1","platform":"instagram","ad_format":"story","ad_id":"AD-77","creative_id":"CR-5"}
```

`campaign_message_delivered` on `paid_media`

```json
{"channel":"paid_media","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-PM-1","media_type":"connected_tv","creative_id":"CR-9","placement_id":"PL-3"}
```

`campaign_message_failed` on `direct_mail`

```json
{"channel":"direct_mail","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-DM-1","mail_type":"postcard","postal_status":"returned_to_sender","failure_reason":"returned_to_sender"}
```

`campaign_message_opened` on `messaging_app`

```json
{"channel":"messaging_app","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","message_id":"M-MA-1","messaging_provider":"whatsapp","template_category":"marketing","read_status":"read"}
```

`campaign_audience_assigned` on `email`

```json
{"channel":"email","campaign_id":"CMP-HOLIDAY-26","variant_id":"A","locale":"en-US","audience_id":"AUD-LAPSED","assignment_reason":"rule","is_control":false}
```

`offer_expired` on `email`

```json
{"offer_id":"OFF-BUNDLE","campaign_id":"CMP-HOLIDAY-26","channel":"email","expiry_reason":"time_elapsed"}
```

## 9. How loss and drift show up by channel

| Problem | Effect on reporting | Sentinel result |
|---|---|---|
| `campaign_message_delivered` events lost for one channel | Delivery rate wrong; open and click rates measured against the wrong base | Incident with `by_channel` breakdown |
| `campaign_message_failed` (bounce) events lost | Bounce rate understated; bad addresses stay on the audience | Incident, MEDIUM |
| `campaign_message_unsubscribed` or `_complaint` events lost | Customers may be messaged after opting out (compliance) | Incident, **HIGH** |
| A push attribute sent on an email event | Event cannot be trusted | Quarantined as `CHANNEL_MISMATCH` |
| An unknown channel value, or a value not allowed for the channel | Channel reporting is split | Quarantined as `ENUM_VIOLATION` |

