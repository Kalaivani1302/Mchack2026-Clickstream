"""Generates docs/EVENT_CATALOG.md from contracts/events.json (single source of truth) and contracts/examples.json."""
from __future__ import annotations

import json
from pathlib import Path

from . import ids as _ids

ROOT = Path(__file__).resolve().parent.parent
FAMILY_ORDER = ["targeting", "delivery", "engagement", "preference", "offer", "purchase", "loyalty"]
FAMILY_NOTE = {"targeting": "Who is in the campaign", "delivery": "Did the message reach the channel and the customer",
               "engagement": "What the customer did with it", "preference": "Opt-outs and complaints (compliance-critical)",
               "offer": "The offer's own lifecycle", "purchase": "Conversion", "loyalty": "Points"}
ORDER = ["campaign_audience_assigned", "campaign_message_suppressed", "campaign_message_sent", "campaign_message_delivered", "campaign_message_failed",
         "campaign_message_opened", "campaign_message_clicked", "campaign_message_dismissed", "campaign_message_replied", "campaign_message_unsubscribed",
         "campaign_message_complaint", "offer_viewed", "offer_clicked", "offer_activated", "offer_redeemed", "offer_expired", "offer_removed",
         "order_completed", "loyalty_points_credited"]


def _vals(spec: dict, restrict=None) -> str:
    v = restrict if restrict is not None else spec.get("enum")
    return ", ".join(f"`{x}`" for x in v) if v else f"({spec['type']})"


def build_markdown() -> str:
    C = json.loads((ROOT / "contracts" / "events.json").read_text())
    X = json.loads((ROOT / "contracts" / "examples.json").read_text())
    ev, meta, chans = C["events"], C["event_meta"], C["channels"]
    msg_events = [e for e in ORDER if e in meta and meta[e]["family"] not in ("purchase", "loyalty")]
    md = ["# Event catalogue", "",
          "_Generated from `contracts/events.json` by `python -m sentinel.catalog`. Edit `sentinel/contract_builder.py`, then regenerate both._", "",
          f"**{len(ev)} event types**, **{len(chans)} campaign channels**, one common envelope, one 16-digit numeric event id.", "",
          "## 1. Event id", "",
          "| Rule | Value |", "|---|---|",
          "| Format | Exactly **16 decimal digits**, first digit 1-9 (`^[1-9][0-9]{15}$`) |",
          "| On the wire | A JSON **string**, never a JSON number |",
          "| In the database | `BIGINT` (a 64-bit integer holds 19 digits) |",
          "| Layout | 9 digits = `100,000,000 + seconds since 2026-01-01 UTC`, then 7 digits (random, or `shard(3) + counter(4)`) |",
          "| Valid until | about 2054 |", "",
          "**Why a string.** A 16-digit number can be larger than 2^53 (9,007,199,254,740,991), the biggest integer a JavaScript number (and many JSON tools) keeps exactly. `9999999999999999` sent as a JSON number is read back as `10000000000000000`.", "",
          "**Collisions.** Ids are created at the source with no coordination, so uniqueness is statistical. The gateway treats a repeated id as an idempotent *replay* only if the content is identical; a repeated id with *different* content is rejected with HTTP 409 and reported, never silently dropped.", "",
          "| Random ids created in the same second | Chance that two collide |", "|---|---|"]
    md += [f"| {n:,} | {_ids.collision_probability(n):.2%} |" for n in (100, 1000, 3000, 10000)]
    md += ["", "Above a few hundred events per second per generator, use the sharded form (`shard` 0-999 per generator instance, `counter` 0-9999 per second), which cannot collide while each shard number is used by one generator.", "",
           "## 2. Envelope (all events)", "", "| Field | Meaning |", "|---|---|",
           "| `event_id` | 16-digit numeric string (above) |", "| `event_type` | One of the types in section 3 |", "| `ts` | When it happened at the source (UTC) |",
           "| `user_id` | Pseudonymous customer id (required; a missing id is quarantined) |", "| `region` | `US` or `CA`; selects the consent policy |",
           "| `schema_version` | Contract version |", "| `payload` | Event-specific attributes, validated against the registered schema |", "",
           "## 3. Event types", ""]
    for fam in FAMILY_ORDER:
        rows = [e for e in ORDER if meta[e]["family"] == fam]
        if not rows:
            continue
        md += [f"### {fam.capitalize()}: {FAMILY_NOTE[fam]}", "", "| Event type | Meaning | Emitted by | Channels | Required attributes |", "|---|---|---|---|---|"]
        for e in rows:
            m, sc = meta[e], ev[e]
            chs = ", ".join(f"`{c}`" for c in m["channels"]) if m["channels"] else "n/a"
            md.append(f"| `{e}` | {m['description']} | {m['source']} | {chs} | {', '.join(f'`{r}`' for r in sc['required'])} |")
        md.append("")
    md += ["## 4. Channels", "", "`channel` is a required attribute of every campaign and offer event. It says where the customer was reached.", "",
           "| Channel | Description | Phase | Events that can occur on it |", "|---|---|---|---|"]
    for ch, info in chans.items():
        es = [e for e in msg_events if ch in meta[e]["channels"]]
        md.append(f"| `{ch}` | {info['description']} | {info['phase']} | {len(es)}: {', '.join(e.replace('campaign_message_', '').replace('campaign_', '') for e in es)} |")
    md += ["", f"Ordering channels (`order_completed.channel`, `offer_redeemed.channel`): {', '.join(f'`{c}`' for c in C['order_channels'])}.",
           "`order_completed` may also carry `campaign_id`, `message_id` and `attributed_channel` (a campaign channel) for last-touch attribution.", ""]
    md += ["### Applicability: which events can occur on which channel", "", "| Event | " + " | ".join(chans) + " |", "|---|" + "---|" * len(chans)]
    for e in msg_events:
        md.append(f"| `{e}` | " + " | ".join("x" if c in meta[e]["channels"] else "" for c in chans) + " |")
    md += ["", "For screen and paid channels (`web`, `kiosk`, `drive_thru`, `menu_board`, `social`, `paid_media`) `delivered` means *the impression was served*, and `clicked` means a tap, click or scan.", "",
           "## 5. Attributes and values per channel", "",
           "Only the attributes listed for a channel are accepted on that channel's events. An attribute that belongs to a different channel is rejected as `CHANNEL_MISMATCH`; a value outside the channel's list is an `ENUM_VIOLATION`; a missing mandatory attribute is `MISSING_REQUIRED`.", ""]
    for ch, info in chans.items():
        evs = [e for e in msg_events if ch in meta[e]["channels"]]
        md += [f"### `{ch}`: {info['description']}", "", "| Attribute | Values | Used on | Mandatory on |", "|---|---|---|---|"]
        for a in info["attributes"]:
            used = [e for e in evs if a in ev[e].get("channel_rules", {}).get(ch, {}).get("allowed", [])]
            need = [e for e in evs if a in ev[e].get("channel_rules", {}).get(ch, {}).get("required", [])]
            if not used:
                continue
            spec = next(ev[e]["properties"][a] for e in used)
            short = lambda xs: ", ".join(x.replace("campaign_message_", "").replace("campaign_", "") for x in xs)
            md.append(f"| `{a}` | {_vals(spec, info['values'].get(a))} | {short(used) if len(used) < len(evs) else 'all'} | {short(need) if need and len(need) < len(evs) else ('all' if need else '')} |")
        md.append("")
    md += ["## 6. Attributes shared by all campaign events", "", "| Attribute | Values | Notes |", "|---|---|---|"]
    sp = ev["campaign_message_sent"]["properties"]
    for a, note in [("campaign_id", "Required"), ("message_id", "Required on message events; groups the lifecycle of one message"), ("variant_id", "A/B variant"),
                    ("audience_id", "Audience the customer was drawn from"), ("journey_id", "Journey orchestration id"), ("locale", "Language and market (matters for Canada)"),
                    ("offer_id", "Offer being promoted"), ("app_version", "App build, when the channel is the app"), ("device_id", "Pseudonymous device id")]:
        md.append(f"| `{a}` | {_vals(sp[a])} | {note} |")
    md += ["", "## 7. Event-specific attributes", "", "| Event | Attribute | Values |", "|---|---|---|"]
    for e in msg_events:
        chan_attrs = set(sum((v.get("allowed", []) + v.get("required", []) for v in ev[e].get("channel_rules", {}).values()), []))
        common = {"campaign_id", "channel", "message_id", "variant_id", "audience_id", "journey_id", "locale", "offer_id", "app_version", "device_id"}
        for a, spec in ev[e]["properties"].items():
            if a in common or a in chan_attrs and a not in ("unsubscribe_method", "unsubscribe_scope"):
                continue
            rv = {ch: v["values"][a] for ch, v in ev[e].get("channel_rules", {}).items() if a in v.get("values", {})}
            md.append(f"| `{e}` | `{a}` | {_vals(spec)}{' (restricted per channel, see below)' if rv else ''} |")
    md += ["", "`unsubscribe_method` values per channel:", ""]
    um = {ch: v["values"]["unsubscribe_method"] for ch, v in ev["campaign_message_unsubscribed"]["channel_rules"].items() if "unsubscribe_method" in v.get("values", {})}
    md += ["| Channel | Allowed `unsubscribe_method` |", "|---|---|"] + [f"| `{c}` | {', '.join(f'`{x}`' for x in v)} |" for c, v in um.items()]
    md += ["", "## 8. One valid example per channel", ""]
    seen = set()
    for x in X:
        ch = x["payload"]["channel"]
        if ch in seen and ch not in ("email", "push", "sms", "in_app"):
            continue
        seen.add(ch)
        md += [f"`{x['event_type']}` on `{ch}`", "", "```json", json.dumps(x["payload"], separators=(",", ":")), "```", ""]
    md += ["## 9. How loss and drift show up by channel", "",
           "| Problem | Effect on reporting | Sentinel result |", "|---|---|---|",
           "| `campaign_message_delivered` events lost for one channel | Delivery rate wrong; open and click rates measured against the wrong base | Incident with `by_channel` breakdown |",
           "| `campaign_message_failed` (bounce) events lost | Bounce rate understated; bad addresses stay on the audience | Incident, MEDIUM |",
           "| `campaign_message_unsubscribed` or `_complaint` events lost | Customers may be messaged after opting out (compliance) | Incident, **HIGH** |",
           "| A push attribute sent on an email event | Event cannot be trusted | Quarantined as `CHANNEL_MISMATCH` |",
           "| An unknown channel value, or a value not allowed for the channel | Channel reporting is split | Quarantined as `ENUM_VIOLATION` |", ""]
    return "\n".join(md) + "\n"


if __name__ == "__main__":
    out = ROOT / "docs" / "EVENT_CATALOG.md"
    out.write_text(build_markdown())
    print("wrote", out, len(out.read_text().splitlines()), "lines")
