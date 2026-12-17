# Sentinel architecture

_Generated from `sentinel/architecture.py`. Edit that file and run `python -m sentinel.architecture` to refresh this document._

## 1. Principles

1. **Observe, don't intercept.** Sentinel never sits in the data path. It reads stage logs and manifests, so it works with any source and any destination.
2. **Reconcile by event ID.** Every source reports a manifest of the IDs it generated. Every stage is compared against it, so loss is proven, not guessed.
3. **Deterministic code computes; the LLM explains.** Numbers, policies and transformations are backend functions. Claude only chooses tools and writes the explanation with evidence IDs.
4. **Propose, approve, execute, audit.** Fixes, exports, overrides and deletions need a human decision and leave an audit record.
5. **Business consequence first.** Incidents are ranked by what they make unreliable (a KPI, an audience, a points balance), not by row counts.

## 2. Diagram

```mermaid
flowchart LR
  subgraph sources["1 · Event sources"]
    mobile_app["Mobile app"]
    campaign["Campaign platform"]
    pos["POS terminal"]
    loyalty["Loyalty platform"]
  end
  subgraph ingestion["2 · Ingestion"]
    gateway["API gateway"]
    kafka["Kafka"]
    sink["Sink connector"]
  end
  subgraph warehouse["3 · Warehouse layers"]
    raw["Raw"]
    bronze["Bronze"]
    gold["Gold"]
  end
  subgraph sentinel["4 · Sentinel control tower"]
    ledger["Event ledger and manifest"]
    radar["Event Loss Radar"]
    guardian["Schema Guardian"]
    consent["Consent gate and DSAR"]
    decision["Decision Integrity"]
    audience["Audience builder and release gate"]
    trust["Trust Score and capacity"]
    copilot["Investigation Copilot"]
    approvals["Human approval and audit"]
  end
  subgraph consumers["5 · Consumers"]
    dashboards["Dashboards"]
    campaign["Campaign platform"]
  end
  mobile_app -->|events| gateway
  campaign -->|campaign events| gateway
  pos -->|orders| gateway
  loyalty -->|points| gateway
  gateway -->|accepted| kafka
  kafka -->|offsets| sink
  sink -->|lands| raw
  raw -->|validate + dedupe| bronze
  bronze -->|model| gold
  gold -->|KPIs| dashboards
  audience ==>|release if Ready| campaign
  mobile_app -.->|manifest| ledger
  campaign -.->|manifest| ledger
  pos -.->|manifest| ledger
  loyalty -.->|manifest| ledger
  gateway -.->|attempt log| ledger
  kafka -.->|offsets| ledger
  raw -.->|landing log| ledger
  ledger -.-> radar
  raw -.->|payloads| guardian
  gold -.->|KPIs| decision
  gold -.->|members| audience
  radar -.-> trust
  guardian -.-> trust
  consent -.->|eligibility| audience
  radar -.->|evidence| copilot
  guardian -.->|evidence| copilot
  decision -.->|evidence| copilot
  trust -.->|gate| audience
  decision ==>|status| dashboards
  copilot ==>|proposes fix| approvals
  approvals ==>|raise quota| gateway
  approvals ==>|re-consume| sink
  approvals ==>|approve repair| guardian
```

Solid arrows: events move. Dotted: Sentinel observes. Thick: Sentinel acts after human approval.

## 3.1 1 · Event sources

Four independent systems that produce the campaign, offer, order and loyalty events.

| Component | What it does | Hackathon build | Production target |
|---|---|---|---|
| **Mobile app** | Produces offer_viewed, offer_activated and order_completed. Keeps an SDK retry queue and posts an audit manifest of every event it generates. | mobile/index.html (phone-first web app; real gateway or in-page simulator) | iOS/Android SDK with offline queue and batching |
| **Campaign platform** | Produces the campaign events (audience assigned, message sent, delivered, failed, opened, clicked, unsubscribed...) across email, push, SMS, in-app, kiosk and more. Runs on its own gateway key and quota. | 'Send campaign wave' in the app (backend simulator) and gateway/sim_client.py | Marketing automation / customer engagement platform event stream |
| **POS terminal** | Produces order_completed for in-store sales. Its amounts are the trusted source for value at risk. | 'In-store POS order' button and gateway/sim_client.py | POS CSV/API batch export |
| **Loyalty platform** | Produces loyalty_points_credited after an order. A separate system from the order, so the two can disagree. | Simulated in the app (credits once, skips, duplicates or credits wrong points) | Loyalty ledger event stream |

## 3.2 2 · Ingestion

Where rate limits, size caps and sink outages silently lose data.

| Component | What it does | Hackathon build | Production target |
|---|---|---|---|
| **API gateway** | Authenticates the key, enforces a per-key rate limit (quota per minute), a payload size cap and an envelope check. Returns 401, 400, 413 or 429. | gateway/server.py (stdlib HTTP; quota 58/min for mobile) | Gravitee / Apigee API management |
| **Kafka** | Durable log with partitions and offsets. Accepted events are safe here even if the warehouse sink fails. | kafka.jsonl with partition and offset per event | Kafka / Confluent / Pub/Sub |
| **Sink connector** | Copies Kafka events into the warehouse landing table. Can drop, repeat or delay events. | warehouse.jsonl with injectable drop, duplicate and delay | Kafka -> BigQuery sink connector |

## 3.3 3 · Warehouse layers

Raw -> Bronze (validated) -> Gold (business-ready).

| Component | What it does | Hackathon build | Production target |
|---|---|---|---|
| **Raw** | Landing table: every event exactly as received, duplicates included. | warehouse.jsonl | BigQuery raw dataset |
| **Bronze** | Validated and de-duplicated by event_id. Invalid events go to quarantine, never silently dropped. | sentinel/decide.py live_bronze() | DBT staging models |
| **Gold** | Business tables: sessions, funnels, conversion, audiences. | sentinel/discover.py and decide.py | DBT marts |

## 3.4 4 · Sentinel control tower

Source- and destination-independent: reconciles, validates, governs, decides and explains.

| Component | What it does | Hackathon build | Production target |
|---|---|---|---|
| **Event ledger and manifest** | Holds the expected event IDs (manifest) and what each stage holds. The basis for every reconciliation. | data/live/*.jsonl read by sentinel/reconcile.py | Warehouse tables fed by SDK/CDP manifests |
| **Event Loss Radar** | Classifies every event as landed, delayed, pending or missing after a grace period; finds the stage where it disappeared; attributes the cause; values affected orders. | sentinel/reconcile.py | Scheduled SQL and streaming checks |
| **Schema Guardian** | Validates against registered contracts; classifies type change, renamed field, missing field, new field; quarantines; previews and applies approved repairs. | sentinel/schema.py, contracts/events.json | Schema registry plus DBT tests |
| **Consent gate and DSAR** | Tags identifiers, keeps consent history with effective times, evaluates region and purpose rules at the point of use, runs deletion across tracked stores with an audit trail. | sentinel/governance.py and decide.py | CMP integration plus policy service |
| **Decision Integrity** | Shows a KPI as a range given unresolved events and says whether a decision is safe: SAFE_PASS, SAFE_FAIL, NOT_SAFE_TO_DECIDE or INSUFFICIENT_EVIDENCE. | sentinel/decide.py offer_conversion() | Semantic layer annotation |
| **Audience builder and release gate** | Builds 'offer activated, no purchase', clusters behaviour, and sets a release status (Ready, Warning, Blocked) per audience, with evidence. | sentinel/decide.py release_status() | Audience service with CDP export |
| **Trust Score and capacity** | Per-source score from completeness, validity, privacy and consent, plus gateway quota headroom and proactive alerts. | sentinel/trust.py and loss.py | Metrics store plus alerting |
| **Investigation Copilot** | Claude with typed tools. Explains what happened, what is affected and what to do, with evidence IDs. Cannot approve, export or erase. | sentinel/copilot.py and tools.py | Claude via API with tool calling |
| **Human approval and audit** | Every fix, export, override and deletion needs a human decision and writes an audit record (subjects stored as hashes). | Approve buttons in the UI; store.audit | Workflow tool (ServiceNow/Jira) plus immutable log |

## 3.5 5 · Consumers

Where bad data becomes a bad decision. Sentinel gates what reaches them.

| Component | What it does | Hackathon build | Production target |
|---|---|---|---|
| **Dashboards** | Campaign performance, daily sales, loyalty ledger. | Control tower KPI cards | Tableau / Looker |
| **Campaign platform** | Email, push and win-back campaigns. Receives only audiences that are Ready. | CSV export of the consented audience | Braze / Salesforce Marketing Cloud |

## 4. Event contracts

Every event uses one envelope; only the payload differs. Contracts live in `contracts/events.json` and drive validation, so adding an event type needs no code change.

| Field | Meaning |
|---|---|
| `event_id` | Globally unique. The key for reconciliation and idempotent replay. |
| `event_type` | `offer_viewed`, `offer_activated`, `order_completed`, `loyalty_points_credited` |
| `ts` | Event time (UTC, from the producer) |
| `user_id` | Customer. Required; its absence is quarantined. |
| `region` | `US` or `CA`; selects the consent policy. |
| `payload` | Event-specific fields, validated against the registered schema. |

Event ids are 16-digit numeric strings (see `docs/EVENT_CATALOG.md`). The catalogue lists all 19 event types, the 12 campaign channels, and every attribute and allowed value per channel.

Journey: `campaign_message_* -> offer_viewed -> offer_activated -> order_completed -> loyalty_points_credited` (produced by different systems).

## 5. How reconciliation works

| Evidence | Produced by | Used for |
|---|---|---|
| Manifest (`/v1/manifest`) | SDK/CDP/POS | The expected set of event IDs, with amounts for orders |
| Attempt log | API gateway | Status per event: 200, 429, 413, 400, 401 |
| Kafka log | Kafka | Partition and offset per accepted event |
| Warehouse landing | Sink connector | What actually landed, when, and how many times |

Every expected event becomes **landed** (arrived within the grace period of gateway acceptance), **delayed** (landed later), **pending** (not yet due), or **missing** (past the grace period and not landed). The first stage where an ID disappears is the loss stage; the cause comes from independent evidence (status code, offset gap, quota versus demand). Duplicates are rows per event ID above one.

## 6. Decision rules

| Decision | Rule |
|---|---|
| **KPI safe to decide** | Range = reported value up to reported + all unavailable order events. `SAFE_PASS` if the worst case meets the target, `SAFE_FAIL` if the best case misses it, otherwise `NOT_SAFE_TO_DECIDE`. No events landed: `INSUFFICIENT_EVIDENCE`. |
| **Audience release** | `BLOCKED` if any member may be present only because of missing or quarantined events; `WARNING` if issues exist that cannot change membership or the warehouse is stale; `READY` otherwise. |
| **Consent** | Latest grant or withdrawal effective at release time. US: allowed unless withdrawn (opt-out). CA: allowed only if granted (opt-in). Demonstration rules, not legal advice. |
| **Trust Score** | 35% completeness, 30% validity, 20% privacy, 15% consent. Green 85+, amber 70+, red below. |
| **Value at risk** | Quoted only from trusted sources (POS, loyalty); app-reported amounts are labelled unverified. It is reporting value at risk, not lost revenue. |

## 7. Interfaces

**Gateway** (`gateway/server.py`)

| Endpoint | Purpose |
|---|---|
| `POST /v1/events` | Ingest events (key required). 200, 400, 401, 413, 429 with `Retry-After`. Idempotent by `event_id`. |
| `POST /v1/manifest` | Record the IDs a source generated |
| `POST /v1/consent` | Append a consent grant or withdrawal with an effective time |
| `GET /v1/stats`, `GET /v1/contracts` | Quota use, status counts, stage row counts; the event contracts |
| `POST /admin/config`, `/admin/replay_sink`, `/admin/reset` | Demo only: quota and fault injection, re-consume Kafka offsets, reset |

**Copilot tools** (`sentinel/tools.py`): `get_trust_scores`, `get_loss_report`, `get_capacity_report`, `get_drift_report`, `trace_impact`, `may_i_use`, `run_dsar_access`, `get_funnel`, `preview_audience`. None of them can approve, export or erase.

## 8. Security and governance

- API keys per source, with a per-key quota. Admin endpoints are unauthenticated and for the demo only.
- Free text and direct identifiers are dropped at Bronze (privacy by design); Gold holds no direct identifiers.
- Data subjects appear in audit records as hashes. Erased users are removed from raw, quarantine, replay buffers and saved audiences, and suppressed from future exports.
- Replays are idempotent and keep original event times.

## 9. Hackathon build versus production

| Concern | Hackathon | Production |
|---|---|---|
| Runtime | Python, pandas, stdlib HTTP, Streamlit | Warehouse SQL or streaming jobs, a service, an orchestrator |
| Storage | JSONL files per stage | Warehouse tables and a metadata store |
| Scale | Thousands of events | Millions per day; ledger computed in SQL |
| Gateway | `gateway/server.py` | Managed API gateway |
| Alerts | Banners and a copilot answer | Slack/Teams/PagerDuty with routing |
| Policy | Demonstration matrix | Legal-approved rules in a policy service |
| Auth | Demo keys | SSO, RBAC, secrets manager |

## 10. Run it

```bash
python gateway/server.py --host 0.0.0.0 --port 8080   # gateway + mobile app (open http://<laptop-ip>:8080 on the phone)
streamlit run app.py                                           # control tower (Architecture and Live pipeline tabs)
python tests/test_live.py                                      # end-to-end tests incl. the app's real JavaScript
```

## 11. Known limits

- The mobile app is a web app (installable as a PWA), not a native iOS/Android build.
- The in-page simulator mirrors the gateway's rules but is a separate implementation (kept in step by tests that run both).
- Scenario events are back-dated so reconciliation windows have elapsed; live taps are real-time and show as pending until the grace period passes.
- Deletion requests (DSAR) and the Claude copilot currently run on the analytical store; extending them to the live gateway files is the next step.
- Policies are illustrative. Detection thresholds need tuning on real volumes.
