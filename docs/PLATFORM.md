# Sentinel platform (v2.0): what the deck says, and where it is in the product

Every page of the control tower (`streamlit run app.py`) reads the **warehouse**: DuckDB by default, SQLite as the zero-install alternative.
The warehouse is filled by the real pipeline (phone app or Generate-data panel -> gateway -> Kafka -> sink loader) or by the simulated demo week.

## Quick start
```
pip install -r requirements.txt          # add duckdb (and confluent-kafka for real Kafka)
python tools/seed_demo.py --db sqlite:data/demo.db      # a simulated week with realistic faults (or: duckdb default)
SENTINEL_DB_URL=sqlite:data/demo.db streamlit run app.py
python tools/run_monitor.py --db sqlite:data/demo.db --once       # the monitor agent, from the command line
```
Real pipeline: start the gateway (`python gateway/server.py --sink external`), the loader (`python tools/run_sink.py`), then use *Pipeline & Sources*.
The original synthetic-week lab is still available: `streamlit run app_synthetic.py`.

## Deck claim -> feature -> proof
| Deck says | Where it lives | Proved by |
|---|---|---|
| Collect & verify: expected vs landed by stage, locate loss | page 1, `reconcile.py` | `test_live_modules` (radar missing == injected 429s + sink drops, exactly) |
| Validate & heal: classify drift, trace impact, repair after approval | page 2, `schema.py`, `livefix.py` | `test_monitor_actions` (repair saved, survives a new session) |
| Govern & protect: tag PII, consent + region rules, "may I use this?", DSAR | page 3, `livegov.py` | `test_live_modules`, `test_monitor_actions` (erasure leaves no identifier anywhere) |
| Discover & act: sessions, funnels, segments | page 4, `livediscover.py` | `test_live_modules` |
| Audiences gated by trust, consent, erasure | page 4, `preview_audience` | override can bypass trust, never consent (tested) |
| Trust score 35/30/20/15, gate at 70 | `livetrust.py`, trend from `trust_history` | `test_live_modules` |
| A copilot explains and proposes; a person approves | `agents.py`, `actions.py`, page *Actions & Audit* | `test_agents` (no tool can approve, export or erase), `test_platform_e2e` |
| Everything is audited | `audit.py`, table `action_audit` (subjects as hashes) | `test_monitor_actions` |
| Any source in | `adapters.py`, gateway `/v1/connect/<name>` | `test_connectors_live` |
| Any warehouse out | `warehouse.py` (DuckDB, SQLite; BigQuery is a stub) | `test_warehouse` |
| Alerts | `monitor.py`, `tools/run_monitor.py`, optional webhook | `test_monitor_actions` |

## The agents
* **Monitor** (background): records trust, raises one alert per distinct problem, resolves it when it clears, optionally posts to a webhook. Observes only.
* **Investigator / Governance / Activation** (chat): routed by an Orchestrator. Offline and deterministic by default; Claude with tool-calling when an API key is set.
  They read through tools and may *propose*; the approval queue is the only way anything runs. A proposal for an erasure never contains the person's id in its title.

## Not verified (be honest in the room)
* DuckDB itself was never executed here (SQLite and a shim cover the same code path); real Kafka and Confluent Cloud were not exercised by these tests.
* The UI is tested against a stub of Streamlit, not a real browser. Look at it once with `streamlit run app.py`.
* Claude mode is tested with a fake client; live API calls were not made.
* The demo week is simulated. Policy rules are illustrative, not legal advice. `BigQuery` is an interface stub.
* Scale: reading the warehouse into memory is fine for hundreds of thousands of events, not billions.
