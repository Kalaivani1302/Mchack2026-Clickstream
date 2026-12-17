# 🛡️ Sentinel: AI Data Trust Control Tower (McHack 2026)

> **One AI-powered control tower, independent of any source or destination, that monitors data health, enforces privacy, and turns trusted data into audiences and insights — with an AI copilot that explains what happened and proposes fixes.**

---

## What problem does it solve?

| Problem | How Sentinel solves it |
|---|---|
| **Silent event loss** — events go missing due to rate limits, payload caps or schema failures, found manually after the fact | Real-time reconciliation across every pipeline stage; exact hop where loss occurred; value-at-risk in dollars |
| **Schema drift** — upstream changes corrupt downstream models quietly | Contract-validated Bronze layer; drift classified by kind and severity; repair previewed on real events; approved by a human |
| **Privacy and consent risk** — PII tracking across sources, consent by region (US vs CA), DSAR — largely manual | PII tagged by column name and value regex; consent rules enforced per region/purpose; "may I use this?" answered instantly; erasure audited end-to-end |
| **Raw data, little value** — business teams struggle to build sessions, funnels and usable audiences | Sessions, campaign-to-purchase funnels, KMeans behavioural segments with recommended plays, audience release with every gate shown |

---

## Architecture

```
Mobile App ──┐
POS ─────────┤                                   ┌─── Bronze validation
Loyalty ─────┼──► API Gateway ──► Kafka ──► DuckDB ──► Sentinel Engine ──► Trust Score
Campaign ────┘   (auth/quota/     (port 9092  (sink       (reconcile/        (alerts /
Any source ──┘    schema check)    or inline)  loader)     heal/govern/        approvals /
                                                            discover)           copilot)
                                                                │
                                              Operations Dashboard (Flask + HTML)
                                              Streamlit Control Tower (app.py)
```

**Consumers:**
- **Native Kafka consumer** (`tools/run_sink.py`) — `confluent-kafka` library, port 9092 (verified reachable)
- **File-based consumer** (`kafka_rest_consumer.py`) — reads gateway JSONL logs → DuckDB continuously, no port 9092 required

---

## Quickstart (3 terminals)

```bash
# Install dependencies
pip install -r requirements.txt
pip install confluent-kafka          # for the native Kafka sink loader

# Terminal 1 — API Gateway
python gateway/server.py --host 0.0.0.0 --port 8080

# Terminal 2 — Kafka → DuckDB sink loader (native, port 9092)
python tools/run_sink.py             # continuous; Ctrl+C to stop
# OR: file-based consumer (no port 9092 needed)
python kafka_rest_consumer.py        # continuous; Ctrl+C to stop

# Terminal 3 — Operations Dashboard
python dashboard.py                  # http://localhost:5050

# Optional: Streamlit control tower
streamlit run app.py --server.port 8085
```

**Configuration:** copy `deploy/.env.example` to `local.env` and fill in your Confluent Cloud credentials and admin token.

---

## The Kafka Consumer

Two consumer implementations are included:

### 1. Native consumer — `tools/run_sink.py` (recommended)
Uses `confluent-kafka` on port 9092. Verified working against Confluent Cloud.

```bash
python tools/run_sink.py             # run continuously
python tools/run_sink.py --once      # drain current messages then exit
python tools/run_sink.py --group my-group  # custom consumer group (re-reads from start)
```

### 2. File-based consumer — `kafka_rest_consumer.py`
Reads the gateway's real-time JSONL stage logs and syncs them into DuckDB every 5 seconds. No `confluent-kafka` package or port 9092 required. Idempotent — safe to restart at any time.

```bash
python kafka_rest_consumer.py        # run continuously (polls every 5 s)
python kafka_rest_consumer.py --once # sync current files then exit
python kafka_rest_consumer.py --status  # show counts then exit
python kafka_rest_consumer.py --reset   # clear state and reload from scratch
```

**Consumer state** is stored in `data/.consumer_state.json` — tracks which JSONL rows have already been loaded so restarts don't create duplicates.

---

## Operations Dashboard (`dashboard.py`)

A Flask + single-page HTML dashboard at **http://localhost:5050** covering every capability of the Streamlit control tower.

### Navigation

| Page | Description |
|---|---|
| **Operations Dashboard** | Executive summary: trust ring, 8 KPIs, pipeline throughput, quality snapshot, alerts, pending approvals, trust history chart |
| **Event Reconciliation** | Expected vs landed per source and pipeline stage. Default view: **last 7 days**. Quick ranges: 7 / 14 / 30 / All time. Stage diagram shows exact loss per hop. PDF download. |
| **Data Quality & Healing** | Schema drift findings with severity; repair preview on real events; approve & apply or queue for review; quarantine breakdown |
| **Privacy & Consent** | PII tagged by column name and value regex; governance action checklist; consent coverage by region and purpose; "May I use this?" decision engine; DSAR locate/export/erase |
| **Audiences & Insights** | Sessions, campaign-to-purchase funnel with distortion analysis, KMeans behavioural segments with recommended plays, audience builder with gate-by-gate preview |
| **Pipeline & Sources** | Live gateway stats (200/429/400 counts), source coverage table, quota management, replay sink, reset gateway |
| **Actions & Audit** | Approval queue (approve/reject inline), alert acknowledgement, full audit trail — subjects stored as hashes only |
| **Event Simulator** | Fault scenarios (rate-limit, contract break, sink trouble, loyalty mismatch) + source-specific forms with live mockups (phone UI for mobile, POS terminal for POS, ledger card for loyalty, wave pipeline for campaign). Heavy scenarios run async — no browser timeouts. |

### Key API endpoints

| Endpoint | Purpose |
|---|---|
| `GET /api/command` | Full ops dashboard snapshot |
| `GET /api/collect?date_from=&date_to=` | Reconciliation with optional date window |
| `GET /api/heal` | Drift findings + quarantine |
| `GET /api/govern` | PII scan + consent + policy matrix |
| `GET /api/discover` | Sessions, funnel, segments, audiences |
| `GET /api/pipeline` | Gateway stats + source counts |
| `GET /api/actions` | Pending approvals + alerts + audit |
| `POST /api/produce` | Fire a scenario (returns job_id for async) |
| `GET /api/job/{id}` | Poll async scenario status |

---

## The Four Trust Pillars

### 1. Event Reconciliation
Compare expected vs landed per source, event type and pipeline stage. Find exactly where loss occurs (gateway / Kafka / sink). Value-at-risk shown in dollars. Date-range filtering with PDF report export.

### 2. Data Quality & Healing
Detect schema drift (type changes, renamed fields, missing fields, enum violations). Classify by severity. Trace downstream impact on metrics and audiences. Repair preview on real quarantined events. Human approval required before any change is applied.

### 3. Privacy & Consent
Tag PII by column name (device_id = pseudonymous identifier) and by value regex (email/phone in free text = leak). Apply consent rules by region (US opt-out, CA opt-in per CASL). Answer "may I use this?" for any dataset/purpose/region combination. Run DSAR locate, export and erase with full audit trail — subject IDs stored only as hashes.

### 4. Audiences & Insights
Build sessions from events using a 30-minute gap rule. Render campaign-to-purchase funnels with distortion analysis (how many events are invisible because they were lost). Cluster customers into behavioural segments (KMeans on recency, orders, spend, engagement, activations) with a recommended marketing play per segment. Release audiences through trust gate → consent gate → erasure suppression — every gate shown with a reason.

---

## Project structure

```
mchack-2026/
├── gateway/
│   ├── server.py              API gateway (auth, quota, schema, Kafka/inline sink)
│   └── sim_client.py          SDK simulator used by traffic scenarios
├── sentinel/                  Core engine (reconcile, schema, govern, discover, agents…)
├── sentinel_ui/               Streamlit page modules
├── sql/                       DuckDB schema + views + JSONL loader
├── tools/
│   ├── run_sink.py            Native Kafka → DuckDB consumer (port 9092, confluent-kafka)
│   └── ...                    Other dev tools
├── data/
│   ├── live/                  Gateway JSONL stage logs (manifest, attempts, kafka, warehouse…)
│   └── sentinel.duckdb        Live warehouse (populated by either consumer)
├── dashboard.py               Flask backend — all API endpoints
├── dashboard_ui/index.html    Single-page Operations Dashboard
├── kafka_rest_consumer.py     File-based consumer (JSONL → DuckDB, no port 9092 needed)
├── app.py                     Streamlit control tower
├── local.env                  Private config — NEVER commit (in .gitignore)
├── requirements.txt           Core dependencies
└── requirements-kafka.txt     confluent-kafka + duckdb (for native sink loader)
```

---

## Running the demo (5 minutes)

1. **Start services** — gateway on 8080, consumer running, dashboard on 5050
2. **Event Simulator → Rate-limit story** — 240 customers burst past the 58/min mobile quota; 42 purchases rejected; watch Event Reconciliation show the gap and the value at risk
3. **Operations Dashboard** — conversion KPI shows NOT SAFE TO DECIDE; audience release BLOCKED
4. **Actions & Audit → Approve: raise quota** — replay rejected events; conversion resolves to SAFE PASS
5. **Event Simulator → Contract break** — string amounts and renamed fields land in quarantine; Data Quality shows the drift; approve the repair
6. **Privacy & Consent → PII tab** — governance action checklist; consent coverage; "May I use this?" for a CA email campaign
7. **Audiences & Insights → Audience Builder** — preview lapsed buyers; every gate shown; approve and release

---

## Tests

```bash
python tests/test_contract.py      # contracts, channel rules, 16-digit ids
python tests/test_sentinel.py      # 24 core engine tests
python tests/test_sql.py           # SQL views match Python reconciler
python tests/test_sink.py          # Kafka → DuckDB loader
python tests/test_pipeline_e2e.py  # gateway + Kafka + loader + DB + Sentinel
python tests/test_live_modules.py  # live module tests
python tools/run_all_checks.py     # full check suite (~3 min)
```

---

## Deployment

See `docs/DEPLOY.md` for Docker, Render and environment variable reference.

Quick check of any deployed instance:
```bash
python tools/smoke_deployed.py --base <url> --admin-token <token>
```

**Security checklist:**
- `local.env` is in `.gitignore` — never commit it
- Admin token required for all `/admin/*` gateway endpoints
- Subjects stored as SHA-256 hashes in the audit trail — never as names or IDs
- Consent rules are illustrative — replace with legal counsel's rules before production use
