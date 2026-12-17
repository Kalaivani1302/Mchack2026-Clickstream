"""Single source of truth for the architecture. The UI diagram, docs and the explainer page are generated from this."""
from __future__ import annotations

LAYERS = [
    ("sources", "1 · Event sources", "Four independent systems that produce the campaign, offer, order and loyalty events."),
    ("ingestion", "2 · Ingestion", "Where rate limits, size caps and sink outages silently lose data."),
    ("warehouse", "3 · Warehouse layers", "Raw -> Bronze (validated) -> Gold (business-ready)."),
    ("sentinel", "4 · Sentinel control tower", "Source- and destination-independent: reconciles, validates, governs, decides and explains."),
    ("consumers", "5 · Consumers", "Where bad data becomes a bad decision. Sentinel gates what reaches them."),
]

# id, layer, name, role, hackathon implementation, production target, criterion, innovation, demo moment
C = [
 dict(id="mobile_app", layer="sources", name="Mobile app", role="Produces offer_viewed, offer_activated and order_completed. Keeps an SDK retry queue and posts an audit manifest of every event it generates.",
      hack="mobile/index.html (phone-first web app; real gateway or in-page simulator)", prod="iOS/Android SDK with offline queue and batching", crit="Collect and Verify",
      innov="The audit manifest gives Sentinel the 'expected' side by event ID, so loss is proven, not guessed.", demo="Tap Promo burst: the phone queues the rejected purchases."),
 dict(id="campaign", layer="sources", name="Campaign platform", role="Produces the campaign events (audience assigned, message sent, delivered, failed, opened, clicked, unsubscribed...) across email, push, SMS, in-app, kiosk and more. Runs on its own gateway key and quota.",
      hack="'Send campaign wave' in the app (backend simulator) and gateway/sim_client.py", prod="Marketing automation / customer engagement platform event stream", crit="Collect and Verify",
      innov="Every campaign event carries a channel, and the rules for each channel's attributes and values are enforced.", demo="A bounce rejected by the campaign quota leaves the email failure count at zero."),
 dict(id="pos", layer="sources", name="POS terminal", role="Produces order_completed for in-store sales. Its amounts are the trusted source for value at risk.",
      hack="'In-store POS order' button and gateway/sim_client.py", prod="POS CSV/API batch export", crit="Collect and Verify",
      innov="Trusted vs unverified amounts: value at risk is only quoted from a trusted source.", demo="A lost POS order shows its exact amount; a lost app order shows 'unverified'."),
 dict(id="loyalty", layer="sources", name="Loyalty platform", role="Produces loyalty_points_credited after an order. A separate system from the order, so the two can disagree.",
      hack="Simulated in the app (credits once, skips, duplicates or credits wrong points)", prod="Loyalty ledger event stream", crit="Collect and Verify",
      innov="Cross-system integrity: every member order needs exactly one correct points credit.", demo="Scenario 4: 4 orders never credited, 74 points owed."),
 dict(id="gateway", layer="ingestion", name="API gateway", role="Authenticates the key, enforces a per-key rate limit (quota per minute), a payload size cap and an envelope check. Returns 401, 400, 413 or 429.",
      hack="gateway/server.py (stdlib HTTP; quota 58/min for mobile)", prod="Gravitee / Apigee API management", crit="Collect and Verify",
      innov="The real cause of the incident: demand above the quota is rejected with HTTP 429.", demo="Promo burst: demand 191% of quota, 429s climb."),
 dict(id="kafka", layer="ingestion", name="Kafka", role="Durable log with partitions and offsets. Accepted events are safe here even if the warehouse sink fails.",
      hack="kafka.jsonl with partition and offset per event", prod="Kafka / Confluent / Pub/Sub", crit="Collect and Verify",
      innov="Offsets let Sentinel prove exactly which ranges the sink skipped and re-consume them.", demo="Sink drop: missing ranges listed per partition."),
 dict(id="sink", layer="ingestion", name="Sink connector", role="Copies Kafka events into the warehouse landing table. Can drop, repeat or delay events.",
      hack="warehouse.jsonl with injectable drop, duplicate and delay", prod="Kafka -> BigQuery sink connector", crit="Collect and Verify",
      innov="Fault injection makes every failure mode reproducible on demand.", demo="Scenario 3: 20% dropped, some repeated, all late."),
 dict(id="raw", layer="warehouse", name="Raw", role="Landing table: every event exactly as received, duplicates included.", hack="warehouse.jsonl", prod="BigQuery raw dataset", crit="Collect and Verify",
      innov="Originals are never changed, so any repair can be replayed and audited.", demo="Quarantined records keep their original payload."),
 dict(id="bronze", layer="warehouse", name="Bronze", role="Validated and de-duplicated by event_id. Invalid events go to quarantine, never silently dropped.", hack="sentinel/decide.py live_bronze()", prod="DBT staging models", crit="Validate and Heal",
      innov="Quarantine plus approved repair plus revalidation before re-entry.", demo="order_total '350' is repaired to 350 and revalidated."),
 dict(id="gold", layer="warehouse", name="Gold", role="Business tables: sessions, funnels, conversion, audiences.", hack="sentinel/discover.py and decide.py", prod="DBT marts", crit="Discover and Act",
      innov="Gold is only as trustworthy as everything upstream, so every Gold number carries a decision status.", demo="Conversion shows 'not safe to decide'."),
 dict(id="ledger", layer="sentinel", name="Event ledger and manifest", role="Holds the expected event IDs (manifest) and what each stage holds. The basis for every reconciliation.", hack="data/live/*.jsonl read by sentinel/reconcile.py", prod="Warehouse tables fed by SDK/CDP manifests", crit="Collect and Verify",
      innov="Reconciles distinct event IDs, not just counts.", demo="Ledger table: expected, accepted, Kafka, warehouse, missing."),
 dict(id="radar", layer="sentinel", name="Event Loss Radar", role="Classifies every event as landed, delayed, pending or missing after a grace period; finds the stage where it disappeared; attributes the cause; values affected orders.", hack="sentinel/reconcile.py", prod="Scheduled SQL and streaming checks", crit="Collect and Verify",
      innov="Ranks incidents by business consequence, not by volume.", demo="'Offer conversion is unreliable: 20 purchase events rejected at the gateway.'"),
 dict(id="guardian", layer="sentinel", name="Schema Guardian", role="Validates against registered contracts; classifies type change, renamed field, missing field, new field; quarantines; previews and applies approved repairs.", hack="sentinel/schema.py, contracts/events.json", prod="Schema registry plus DBT tests", crit="Validate and Heal",
      innov="Repair preview: sample before/after records and validation result before anything changes.", demo="Rename offerId -> offer_id previewed, approved, replayed."),
 dict(id="consent", layer="sentinel", name="Consent gate and DSAR", role="Tags identifiers, keeps consent history with effective times, evaluates region and purpose rules at the point of use, runs deletion across tracked stores with an audit trail.", hack="sentinel/governance.py and decide.py", prod="CMP integration plus policy service", crit="Govern and Protect",
      innov="Permission is checked when the audience is released, not just when data was collected.", demo="Withdraw consent: the customer drops out of the export."),
 dict(id="decision", layer="sentinel", name="Decision Integrity", role="Shows a KPI as a range given unresolved events and says whether a decision is safe: SAFE_PASS, SAFE_FAIL, NOT_SAFE_TO_DECIDE or INSUFFICIENT_EVIDENCE.", hack="sentinel/decide.py offer_conversion()", prod="Semantic layer annotation", crit="Discover and Act",
      innov="Makes no assumption about why events are missing, so the range is always honest.", demo="Reported 20% vs a 30% target, true value between 20% and 60%: verdict could flip."),
 dict(id="audience", layer="sentinel", name="Audience builder and release gate", role="Builds 'offer activated, no purchase', clusters behaviour, and sets a release status (Ready, Warning, Blocked) per audience, with evidence.", hack="sentinel/decide.py release_status()", prod="Audience service with CDP export", crit="Discover and Act",
      innov="Blocks only when open issues could change who is in the audience, and names the phantom members.", demo="20 customers are in the win-back audience only because their purchase was rejected."),
 dict(id="trust", layer="sentinel", name="Trust Score and capacity", role="Per-source score from completeness, validity, privacy and consent, plus gateway quota headroom and proactive alerts.", hack="sentinel/trust.py and loss.py", prod="Metrics store plus alerting", crit="Collect and Verify",
      innov="A leading indicator: the quota was above 80% days before the first rejection.", demo="Mobile RED 47, GREEN 90 after approved fixes."),
 dict(id="copilot", layer="sentinel", name="Investigation Copilot", role="Claude with typed tools. Explains what happened, what is affected and what to do, with evidence IDs. Cannot approve, export or erase.", hack="sentinel/copilot.py and tools.py", prod="Claude via API with tool calling", crit="AI copilot",
      innov="Backend code computes every number; the LLM only explains and cites.", demo="'Why did conversion fall?' -> evidence panel with tool calls."),
 dict(id="approvals", layer="sentinel", name="Human approval and audit", role="Every fix, export, override and deletion needs a human decision and writes an audit record (subjects stored as hashes).", hack="Approve buttons in the UI; store.audit", prod="Workflow tool (ServiceNow/Jira) plus immutable log", crit="Responsible AI",
      innov="Automation proposes, people decide, everything is traceable.", demo="Audit tab lists each approval."),
 dict(id="dashboards", layer="consumers", name="Dashboards", role="Campaign performance, daily sales, loyalty ledger.", hack="Control tower KPI cards", prod="Tableau / Looker", crit="Discover and Act",
      innov="Every KPI carries its decision status.", demo="A number with a trust badge."),
 dict(id="campaign", layer="consumers", name="Campaign platform", role="Email, push and win-back campaigns. Receives only audiences that are Ready.", hack="CSV export of the consented audience", prod="Braze / Salesforce Marketing Cloud", crit="Discover and Act",
      innov="Data must be reliable and consented before it can become a campaign.", demo="Blocked, then fixed, then a smaller Ready audience."),
]

# kind: data = events move, observe = Sentinel reads, control = Sentinel acts (after human approval)
E = [
 ("mobile_app", "gateway", "events", "data"), ("campaign", "gateway", "campaign events", "data"), ("pos", "gateway", "orders", "data"), ("loyalty", "gateway", "points", "data"),
 ("gateway", "kafka", "accepted", "data"), ("kafka", "sink", "offsets", "data"), ("sink", "raw", "lands", "data"),
 ("raw", "bronze", "validate + dedupe", "data"), ("bronze", "gold", "model", "data"),
 ("gold", "dashboards", "KPIs", "data"), ("audience", "campaign", "release if Ready", "control"),
 ("mobile_app", "ledger", "manifest", "observe"), ("campaign", "ledger", "manifest", "observe"), ("pos", "ledger", "manifest", "observe"), ("loyalty", "ledger", "manifest", "observe"),
 ("gateway", "ledger", "attempt log", "observe"), ("kafka", "ledger", "offsets", "observe"), ("raw", "ledger", "landing log", "observe"),
 ("ledger", "radar", "", "observe"), ("raw", "guardian", "payloads", "observe"), ("gold", "decision", "KPIs", "observe"), ("gold", "audience", "members", "observe"),
 ("radar", "trust", "", "observe"), ("guardian", "trust", "", "observe"), ("consent", "audience", "eligibility", "observe"),
 ("radar", "copilot", "evidence", "observe"), ("guardian", "copilot", "evidence", "observe"), ("decision", "copilot", "evidence", "observe"),
 ("trust", "audience", "gate", "observe"), ("decision", "dashboards", "status", "control"),
 ("copilot", "approvals", "proposes fix", "control"), ("approvals", "gateway", "raise quota", "control"), ("approvals", "sink", "re-consume", "control"),
 ("approvals", "guardian", "approve repair", "control"),
]

STORY = [
 ("A promo drives traffic over the API quota", ["mobile_app", "gateway"], "Demand reaches 191% of the 58 per minute quota. Purchases are rejected with HTTP 429 and parked in the phone's retry queue."),
 ("The dashboard says the campaign failed", ["gold", "dashboards"], "Reported conversion is 20% against a 30% target. Nothing errored, so nobody is alerted."),
 ("Sentinel reconciles event IDs", ["ledger", "radar"], "Expected IDs from the manifest are compared with each stage. 20 purchase events never got past the gateway; cause HTTP 429 with the quota and peak as evidence."),
 ("The decision is marked unsafe", ["decision", "audience"], "Conversion could be anywhere from 20% to 60%, so the verdict could flip. The win-back audience contains 20 customers only because their purchase was rejected: Blocked."),
 ("The copilot explains with evidence", ["copilot", "trust"], "Plain-language answer, evidence IDs, affected metrics and audiences, and the action that restores trust."),
 ("A human approves the fix", ["approvals", "gateway"], "Raise the quota to the recommended value. The phone replays the queue (idempotent by event ID)."),
 ("Data is reconciled; consent is applied", ["ledger", "consent"], "Missing events: 0. True conversion 60%: PASS. Withdrawn and unknown-in-opt-in customers are excluded with rule IDs."),
 ("The audience is released", ["audience", "campaign"], "A smaller, correct, consented audience becomes Ready and reaches the campaign platform."),
]

KIND_STYLE = {"data": 'color="#555555"', "observe": 'color="#2b6cb0", style=dashed', "control": 'color="#c0392b", style=bold'}


def to_dot() -> str:
    lines = ['digraph G {', 'rankdir=LR; splines=true; nodesep=0.25; ranksep=0.6; fontname="Helvetica";',
             'node [shape=box, style="rounded,filled", fillcolor="#f7f3ea", fontname="Helvetica", fontsize=11];', 'edge [fontname="Helvetica", fontsize=9];']
    for lid, title, _ in LAYERS:
        lines.append(f'subgraph cluster_{lid} {{ label="{title}"; style="rounded,dashed"; color="#999999"; fontsize=12;')
        for c in C:
            if c["layer"] == lid:
                fill = "#fde8e8" if lid == "sentinel" else "#f7f3ea"
                lines.append(f'  {c["id"]} [label="{c["name"]}", fillcolor="{fill}"];')
        lines.append("}")
    for a, b, lab, kind in E:
        lines.append(f'{a} -> {b} [label="{lab}", {KIND_STYLE[kind]}];')
    lines.append("}")
    return "\n".join(lines)


def to_mermaid() -> str:
    out = ["flowchart LR"]
    for lid, title, _ in LAYERS:
        out.append(f'  subgraph {lid}["{title}"]')
        out += [f'    {c["id"]}["{c["name"]}"]' for c in C if c["layer"] == lid]
        out.append("  end")
    arrow = {"data": "-->", "observe": "-.->", "control": "==>"}
    for a, b, lab, kind in E:
        out.append(f'  {a} {arrow[kind]}{"|" + lab + "|" if lab else ""} {b}')
    return "\n".join(out)


def to_json() -> dict:
    return dict(layers=[dict(id=i, title=t, blurb=b) for i, t, b in LAYERS], components=C,
                edges=[dict(a=a, b=b, label=l, kind=k) for a, b, l, k in E],
                story=[dict(title=t, nodes=n, text=x) for t, n, x in STORY])


def to_markdown() -> str:
    comp = lambda lid: [c for c in C if c["layer"] == lid]
    md = ["# Sentinel architecture", "",
          "_Generated from `sentinel/architecture.py`. Edit that file and run `python -m sentinel.architecture` to refresh this document._", "",
          "## 1. Principles", "",
          "1. **Observe, don't intercept.** Sentinel never sits in the data path. It reads stage logs and manifests, so it works with any source and any destination.",
          "2. **Reconcile by event ID.** Every source reports a manifest of the IDs it generated. Every stage is compared against it, so loss is proven, not guessed.",
          "3. **Deterministic code computes; the LLM explains.** Numbers, policies and transformations are backend functions. Claude only chooses tools and writes the explanation with evidence IDs.",
          "4. **Propose, approve, execute, audit.** Fixes, exports, overrides and deletions need a human decision and leave an audit record.",
          "5. **Business consequence first.** Incidents are ranked by what they make unreliable (a KPI, an audience, a points balance), not by row counts.", "",
          "## 2. Diagram", "", "```mermaid", to_mermaid(), "```", "",
          "Solid arrows: events move. Dotted: Sentinel observes. Thick: Sentinel acts after human approval.", ""]
    for lid, title, blurb in LAYERS:
        md += [f"## 3.{[l[0] for l in LAYERS].index(lid) + 1} {title}", "", blurb, "",
               "| Component | What it does | Hackathon build | Production target |", "|---|---|---|---|"]
        md += [f"| **{c['name']}** | {c['role']} | {c['hack']} | {c['prod']} |" for c in comp(lid)] + [""]
    md += ["## 4. Event contracts", "",
           "Every event uses one envelope; only the payload differs. Contracts live in `contracts/events.json` and drive validation, so adding an event type needs no code change.", "",
           "| Field | Meaning |", "|---|---|",
           "| `event_id` | Globally unique. The key for reconciliation and idempotent replay. |", "| `event_type` | `offer_viewed`, `offer_activated`, `order_completed`, `loyalty_points_credited` |",
           "| `ts` | Event time (UTC, from the producer) |", "| `user_id` | Customer. Required; its absence is quarantined. |", "| `region` | `US` or `CA`; selects the consent policy. |",
           "| `payload` | Event-specific fields, validated against the registered schema. |", "",
           "Event ids are 16-digit numeric strings (see `docs/EVENT_CATALOG.md`). The catalogue lists all 19 event types, the 12 campaign channels, and every attribute and allowed value per channel.", "",
           "Journey: `campaign_message_* -> offer_viewed -> offer_activated -> order_completed -> loyalty_points_credited` (produced by different systems).", "",
           "## 5. How reconciliation works", "",
           "| Evidence | Produced by | Used for |", "|---|---|---|",
           "| Manifest (`/v1/manifest`) | SDK/CDP/POS | The expected set of event IDs, with amounts for orders |",
           "| Attempt log | API gateway | Status per event: 200, 429, 413, 400, 401 |", "| Kafka log | Kafka | Partition and offset per accepted event |",
           "| Warehouse landing | Sink connector | What actually landed, when, and how many times |", "",
           "Every expected event becomes **landed** (arrived within the grace period of gateway acceptance), **delayed** (landed later), **pending** (not yet due), or **missing** (past the grace period and not landed). The first stage where an ID disappears is the loss stage; the cause comes from independent evidence (status code, offset gap, quota versus demand). Duplicates are rows per event ID above one.", "",
           "## 6. Decision rules", "",
           "| Decision | Rule |", "|---|---|",
           "| **KPI safe to decide** | Range = reported value up to reported + all unavailable order events. `SAFE_PASS` if the worst case meets the target, `SAFE_FAIL` if the best case misses it, otherwise `NOT_SAFE_TO_DECIDE`. No events landed: `INSUFFICIENT_EVIDENCE`. |",
           "| **Audience release** | `BLOCKED` if any member may be present only because of missing or quarantined events; `WARNING` if issues exist that cannot change membership or the warehouse is stale; `READY` otherwise. |",
           "| **Consent** | Latest grant or withdrawal effective at release time. US: allowed unless withdrawn (opt-out). CA: allowed only if granted (opt-in). Demonstration rules, not legal advice. |",
           "| **Trust Score** | 35% completeness, 30% validity, 20% privacy, 15% consent. Green 85+, amber 70+, red below. |",
           "| **Value at risk** | Quoted only from trusted sources (POS, loyalty); app-reported amounts are labelled unverified. It is reporting value at risk, not lost revenue. |", "",
           "## 7. Interfaces", "",
           "**Gateway** (`gateway/server.py`)", "",
           "| Endpoint | Purpose |", "|---|---|",
           "| `POST /v1/events` | Ingest events (key required). 200, 400, 401, 413, 429 with `Retry-After`. Idempotent by `event_id`. |",
           "| `POST /v1/manifest` | Record the IDs a source generated |", "| `POST /v1/consent` | Append a consent grant or withdrawal with an effective time |",
           "| `GET /v1/stats`, `GET /v1/contracts` | Quota use, status counts, stage row counts; the event contracts |",
           "| `POST /admin/config`, `/admin/replay_sink`, `/admin/reset` | Demo only: quota and fault injection, re-consume Kafka offsets, reset |", "",
           "**Copilot tools** (`sentinel/tools.py`): `get_trust_scores`, `get_loss_report`, `get_capacity_report`, `get_drift_report`, `trace_impact`, `may_i_use`, `run_dsar_access`, `get_funnel`, `preview_audience`. None of them can approve, export or erase.", "",
           "## 8. Security and governance", "",
           "- API keys per source, with a per-key quota. Admin endpoints are unauthenticated and for the demo only.",
           "- Free text and direct identifiers are dropped at Bronze (privacy by design); Gold holds no direct identifiers.",
           "- Data subjects appear in audit records as hashes. Erased users are removed from raw, quarantine, replay buffers and saved audiences, and suppressed from future exports.",
           "- Replays are idempotent and keep original event times.", "",
           "## 9. Hackathon build versus production", "",
           "| Concern | Hackathon | Production |", "|---|---|---|",
           "| Runtime | Python, pandas, stdlib HTTP, Streamlit | Warehouse SQL or streaming jobs, a service, an orchestrator |",
           "| Storage | JSONL files per stage | Warehouse tables and a metadata store |", "| Scale | Thousands of events | Millions per day; ledger computed in SQL |",
           "| Gateway | `gateway/server.py` | Managed API gateway |", "| Alerts | Banners and a copilot answer | Slack/Teams/PagerDuty with routing |",
           "| Policy | Demonstration matrix | Legal-approved rules in a policy service |", "| Auth | Demo keys | SSO, RBAC, secrets manager |", "",
           "## 10. Run it", "",
           "```bash", "python gateway/server.py --host 0.0.0.0 --port 8080   # gateway + mobile app (open http://<laptop-ip>:8080 on the phone)",
           "streamlit run app.py                                           # control tower (Architecture and Live pipeline tabs)", "python tests/test_live.py                                      # end-to-end tests incl. the app's real JavaScript",
           "```", "", "## 11. Known limits", "",
           "- The mobile app is a web app (installable as a PWA), not a native iOS/Android build.",
           "- The in-page simulator mirrors the gateway's rules but is a separate implementation (kept in step by tests that run both).",
           "- Scenario events are back-dated so reconciliation windows have elapsed; live taps are real-time and show as pending until the grace period passes.",
           "- Deletion requests (DSAR) and the Claude copilot currently run on the analytical store; extending them to the live gateway files is the next step.",
           "- Policies are illustrative. Detection thresholds need tuning on real volumes."]
    return "\n".join(md) + "\n"


if __name__ == "__main__":
    from pathlib import Path
    out = Path(__file__).resolve().parent.parent / "docs" / "ARCHITECTURE.md"
    out.write_text(to_markdown())
    print("wrote", out)
