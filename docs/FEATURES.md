# What is built, and how to check it

## 0. Check everything with one command
```bash
python tools/run_all_checks.py                      # about 5 minutes: 120 tests + 3 smoke tests, one table at the end
python tools/run_all_checks.py --deployed http://127.0.0.1:8080 --admin-token TOKEN     # also smoke-test a running gateway
python tools/run_all_checks.py --confluent          # also test YOUR Confluent Cloud cluster (reads local.env)
```
It prints PASS / FAIL / SKIPPED per area. A check that needs Node, DuckDB or Streamlit and cannot run says SKIPPED; it is never counted as passed.

## 1. Inventory
Status: **Tested** = an automated check passes; **Manual** = no automated check, you verify it by eye; **Untested** = written but never run.

### A. The event model
| Feature | What it does | How to check | Status |
|---|---|---|---|
| 19 event types, 12 campaign channels | Targeting, delivery, engagement, opt-out, offer, order and loyalty events, each with a required `channel` | Read `docs/EVENT_CATALOG.md` | Tested (`test_contract`) |
| Channel-specific attributes and values | Only the attributes and values valid for a channel are accepted (a push attribute on an email event is rejected) | `python tests/test_contract.py`: 7 tests with failing and passing cases | Tested |
| 16-digit numeric event ids | String on the wire, `BIGINT` in the database, time-based layout | `python -c "from sentinel import ids; print(ids.new_event_id())"` | Tested |
| Id collision guard | Same id with different content is rejected (HTTP 409), never silently dropped as a "replay" | `tests/test_live.py` (`test_event_id_rules_and_collision_guard`) | Tested |

### B. The phone app (`http://<gateway>:8080`, or `mobile/index.html`)
| Feature | How to check | Status |
|---|---|---|
| Offers, Order and Rewards screens create real events | Tap **Activate**, place an order, open **Rewards**: points appear; Lab counters (200) rise | Tested by running its JavaScript; **Manual** in a real browser |
| Live vs simulator mode | Lab shows **LIVE** when it reaches the gateway, **SIMULATOR** otherwise | Tested |
| Four scripted scenarios (Lab) | Click **Run** on each: 1 rate limit, 2 contract break, 3 sink loses and repeats, 4 loyalty mismatch | Tested |
| Promo burst, POS order, Replay undelivered, SDK auto-retry | Lab buttons **Promo burst**, **In-store POS order**, **Replay undelivered** | Tested (burst, replay); **Manual** (POS button) |
| Campaign wave | Lab **Send campaign wave** for email, push, sms, in_app or kiosk: every event it sends passes the contract | Tested for all five channels |
| Gateway controls | Quota, sink drop %, duplicate %, **Re-consume Kafka offsets**, **Reset demo data**, admin-token box | Tested through the scenarios; **Manual** in the UI |

### C. The gateway (`python gateway/server.py`)
| Feature | How to check | Status |
|---|---|---|
| API keys (401), size cap (413), malformed JSON or bad id (400), per-key quota (429 with `Retry-After`) | `python tools/smoke_deployed.py --base http://127.0.0.1:8080` | Tested |
| Idempotent replays, id collisions (409) | same smoke test | Tested |
| Admin endpoints protected by token (or this machine only) | smoke test with `--expect-admin-protected` | Tested |
| `/healthz`, `/v1/stats`, `/v1/contracts`, serves the app at `/` | open them in a browser | Tested |
| Storage guard (503 when `MAX_ROWS` is reached) | `tests/test_deploy.py` | Tested |
| **Kafka mode over REST**: writes each accepted event to `clickstream-ingestion`, logs the real partition and offset; a Kafka failure answers 503 and the retry writes exactly once | start it with the `KAFKA_*` settings: the start-up line says `kafka: REST https://...`; `/v1/stats` has a `kafka` block | Tested against a **local imitation** of Confluent's API. **Untested on your real cluster** |

### D. Event Loss Radar (`sentinel/reconcile.py`)
| Feature | What it shows | How to check | Status |
|---|---|---|---|
| Reconciliation by event id across source, gateway, Kafka, warehouse | Every expected event is **landed, delayed, pending or missing**, with the stage where it stopped | Control tower > **Live pipeline** after Scenario 1 | Tested |
| Causes from independent evidence | Rate limit (429), payload too large (413), malformed (400), bad key (401), Kafka write failed (503), sink drop with offset ranges, undelivered | Live pipeline incident cards | Tested |
| Rate-limit evidence | Quota vs peak demand, recommended quota | Incident card for Scenario 1 | Tested |
| Duplicates, late arrivals, id collisions | Separate incident types | Scenario 3 | Tested |
| Value at risk | Order amounts from **trusted** sources only; app amounts shown as unverified. Labelled *reporting value at risk*, not lost revenue | Incident card after a lost POS order | Tested |
| Business consequence and channel breakdown | "Opt-outs may be missed", affected metrics and dashboards, losses by channel | Incident card | Tested |

### E. Schema Guardian (`sentinel/schema.py`)
| Feature | How to check | Status |
|---|---|---|
| Drift detected and classified: type change, renamed field, missing field, new field, bad enum value, channel mismatch | Scenario 2, then Live pipeline > **Schema Guardian** | Tested |
| Quarantine keeps the original payload | Live pipeline, quarantine table | Tested |
| **Repair preview** with before/after records, then **Approve repair and replay** | Open a drift item, read the preview, click the button | Tested |
| Unfixable problems stay quarantined and are escalated | Missing `order_id` or customer id stays in quarantine | Tested |

### F. Decision layer (`sentinel/decide.py`)
| Feature | How to check | Status |
|---|---|---|
| **KPI decision integrity**: reported conversion, the range it could be given missing events, and SAFE_PASS / SAFE_FAIL / NOT_SAFE_TO_DECIDE / INSUFFICIENT_EVIDENCE | Live pipeline after Scenario 1: reported about 24%, could be up to 41.7%, **NOT_SAFE_TO_DECIDE** | Tested |
| **Audience release**: "offer activated, no purchase" is **Ready / Warning / Blocked**, naming the customers present only because their purchase was lost | Same screen: **BLOCKED** | Tested |
| Consent history, effective-dated, evaluated when the audience is released (US opt-out, CA opt-in) | Withdraw consent in the app's Customer panel, refresh | Tested |
| Loyalty integrity: orders with no credit, duplicate credits, wrong points, credits with no order | Scenario 4: 4 orders uncredited, 74 points owed | Tested |

### G. Control tower tabs (`streamlit run app.py`)
| Tab | What it does | Status |
|---|---|---|
| **Architecture** | Generated diagram, layer explanations, the incident story | Tested against a stub of Streamlit |
| **Live pipeline** | Everything in D, E, F; **Approve: raise quota**, **Approve: re-consume missing Kafka offsets**; can read the gateway over HTTP with a token | Tested against a stub; **Manual** in real Streamlit |
| **Overview** | Trust Score per source (completeness, validity, privacy, consent) on the synthetic week | Tested |
| **1 Collect & Verify** | Loss waterfall, hourly expected vs landed, incidents, Kafka offset gaps, capacity headroom alerts | Tested |
| **2 Validate & Heal** | Drift table, proposed fixes, **Approve all auto-fixable**: mobile 47.1 RED becomes 90.4 GREEN | Tested |
| **3 Govern & Protect** | PII findings, policy matrix, "May I use this?", DSAR access and delete with an audit record | Tested |
| **4 Discover & Act** | Funnel, how loss distorts conversion, KMeans segments, audience export blocked below the trust threshold, consent-filtered | Tested |
| **Copilot** | Six question buttons plus free text, with an evidence panel; cannot approve, export or erase. Works offline | Tested offline; **live Claude calls untested**. It answers about the synthetic week, not the live data |
| **Audit** | Every approval and action | Tested |

### H. Data model and DuckDB
| Feature | How to check | Status |
|---|---|---|
| 22 sample events from four sources covering every failure | `data/samples/`; regenerate with `python tools/make_samples.py` | Tested |
| 11 tables and 8 views (`sql/schema.sql`, `sql/views_duckdb.sql`) that reproduce the Python reconciler | `python tests/test_sql.py` | Tested on SQLite; **DuckDB untested** |
| One-command DuckDB creation | `python tools/create_duckdb.py --load-samples`, then the queries in `docs/DUCKDB.md` | Logic tested on SQLite; **the DuckDB run is yours** |

### I. Kafka and configuration
| Feature | How to check | Status |
|---|---|---|
| Kafka REST client (produce, topics, errors) | `python tests/test_kafka_rest.py` | Tested against a local imitation |
| Connectivity checks: REST over 443 and native over 9092 | `python tools/check_confluent.py --rest --create-topics` (and without `--rest`) | Logic tested; **your cluster untested** |
| Private config file `local.env`, git-ignored, never logged, plus a scan that fails if a secret enters the project tree | `python tests/test_envfile.py` | Tested |

### K. The Kafka to DuckDB pipeline (`docs/PIPELINE.md`)
| Feature | How to check | Status |
|---|---|---|
| **Sink loader** (`tools/run_sink.py`): reads both topics, lands each event in DuckDB with its Kafka partition and offset; database write first, Kafka commit second, every insert idempotent | Run it; it prints `loaded N events` | Logic tested with an in-memory Kafka and SQLite. **Real Kafka and DuckDB never run** |
| Bad messages go to a `dead_letter` table; the loader keeps going | `SELECT * FROM dead_letter` | Tested |
| Demo faults (drop %, duplicate %, delay) applied by the loader, driven from the gateway | Generate data > **3 · Warehouse sink trouble** | Tested |
| **Approve: re-consume**: the loader re-reads exactly the offsets that never landed, once | Approve button on the sink incident | Tested |
| **Reset** clears the gateway logs and the DuckDB tables; Kafka messages from before it are ignored, by exact offset | **Reset all data** | Tested |
| Gateway `--sink external`: it stops playing the warehouse and publishes faults, reset and re-consume signals | start it with `--sink external` | Tested |
| History (backfill) also flows through Kafka and lands as history, not as a false "late arrival" | Generate data > **1 · Rate-limit story**: the only incident is the rate limit | Tested |
| **Control tower reads DuckDB**: data-source selector, a status line per hop, "N events not in DuckDB yet" | Live pipeline > Data source = DuckDB | Tested against a stub of Streamlit and a SQLite shim of DuckDB |
| **Generate data panel**: rate-limit story, contract break, sink trouble, loyalty mismatch, a campaign wave for any of 5 channels, replay rejected events, clear faults, reset | The buttons at the top of Live pipeline | Tested (the generators and every button) |
| Single-writer safety: the loader opens DuckDB only for each batch and waits politely if it is locked; readers wait too | `tests/test_sink.py` | Tested with a fake lock |

### J. Deployment and explanation
| Feature | How to check | Status |
|---|---|---|
| 25-check smoke test for any deployed gateway | `python tools/smoke_deployed.py --base URL --admin-token T` | Tested locally; **hosted deployment untested** |
| Docker files, Render blueprint, runbook with a 10-step phone acceptance test | `docs/DEPLOY.md` | Files only; **Docker and Render untested** |
| Interactive architecture explainer | open `docs/architecture_explainer.html` or the published link | Tested against a fake DOM; **Manual** in a browser |

## 2. A ten-minute hands-on check
1. `python gateway/server.py` (add `ADMIN_TOKEN=demo` if you set a token) and open `http://127.0.0.1:8080`. **Expect:** the Lab shows LIVE.
2. In the app tap an offer's **Activate**, then Order, place an order. **Expect:** a toast, then points under **Rewards**.
3. Lab > **Scenario 1 > Run**. **Expect:** a message that roughly 40 of 100 purchases were rejected (HTTP 429).
4. `streamlit run app.py` > **Live pipeline** > **Refresh**. **Expect:** a rate-limit incident, conversion marked **NOT_SAFE_TO_DECIDE**, the audience **BLOCKED**.
5. Click **Approve: raise quota**. In the app tap **Replay undelivered**. Refresh. **Expect:** nothing missing, **SAFE_PASS**, audience no longer blocked.
6. Lab > **Scenario 2**. **Expect:** schema items for type change, renamed field and missing field; open one and read the repair preview before approving.
7. Lab > **Scenario 4**. **Expect:** 4 orders without points, 74 points owed.
8. **Overview** tab: three sources with Trust Scores (mobile app RED). **2 Validate & Heal** > **Approve all auto-fixable**: mobile turns GREEN. **4 Discover & Act**: export blocked before, allowed after.
9. **Copilot** tab > **What happened?**: open the Evidence panel.
10. `python tools/create_duckdb.py --load-samples`, then `SELECT * FROM v_loss_incidents;`.

## 3. Not built
- **Trust scores, the other tabs and the copilot on your own data.** The top figures, Overview, the four modules and Copilot still show the synthetic week; only **Live pipeline** reads your data (and, with the loader, DuckDB).
- The **copilot** and **data-subject deletion** on the live data (they work on the synthetic week).
- Campaign **launch-readiness forecast**, the **multi-seed accuracy scorecard**, windowed-count and sequence-number detection for very high volume.
- Detection runs on **refresh**, not continuously; no Slack or Teams alerts.
- A native iOS or Android app (the phone app is a web app).

## 4. Never verified by anyone yet
The pages in a real browser, real Streamlit rendering, Docker, Render, a real phone, live Claude answers, DuckDB itself, **the loader against a real Kafka consumer**, and your actual Confluent Cloud cluster. `run_all_checks.py` flags which of these it can reach on your machine.
