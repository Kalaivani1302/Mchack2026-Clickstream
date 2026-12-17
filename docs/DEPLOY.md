# Deploy and test Sentinel

## 0. What this deploys, and what it does not
| Deployed here | Not part of this deployment |
|---|---|
| **Gateway** (`gateway/server.py`): API keys, rate-limit quota, size cap, 16-digit id checks, stage logs; also serves the **phone app** at `/`. **Optionally writes every accepted event to Confluent Cloud over REST** and logs the real partition and offset | The **sink loader and DuckDB**: not written yet. In Kafka mode the warehouse step is still simulated inside the gateway, so Kafka is real but the landing table is not read from Kafka |
| **Control tower** (`app.py`, Streamlit): reads the gateway's logs, locally or over HTTP | A commercial API gateway product |

Everything below was tested in a Linux sandbox as real server processes. **Not tested:** Docker, Render, Streamlit Community Cloud, a real phone browser, and real Streamlit rendering.

## 1. Configuration (environment variables, or the private `local.env` file)
Every setting below can also be written in `local.env` in the project folder (see `docs/CONFLUENT_SETUP.md`). Real environment variables win. On a host (Render, Docker) set them in the host's secret settings; do not upload `local.env`.

| Variable | Meaning | Default |
|---|---|---|
| `PORT` | Port to listen on (hosts set this for you) | 8080 |
| `HOST` | Address to bind | `0.0.0.0` if `PORT` is set, else `127.0.0.1` |
| `ADMIN_TOKEN` | Required for `/admin/*` (quota changes, fault injection, log export, reset). **Set it on anything reachable by others.** | none |
| `OPEN_ADMIN` | `1` = allow `/admin/*` from any address with no token (trusted LAN demo only) | `0` |
| `MOBILE_QUOTA` | Mobile app requests per minute | 58 |
| `CAP_KB` | Largest request body accepted | 64 |
| `DATA_DIR` | Where the stage logs are written | `data/live` |
| `MAX_ROWS` | Stop accepting events after this many log rows (disk guard, answers 503) | 500000 |
| `API_KEYS_JSON` | Replace the demo keys: `{"<key>":"<source>"}` | demo keys |
| `KAFKA_REST_ENDPOINT`, `KAFKA_CLUSTER_ID`, `KAFKA_API_KEY`, `KAFKA_API_SECRET` | Set **all four** to write accepted events to Confluent Cloud over HTTPS 443. Set none for file mode. A partial set stops the gateway at start-up. | off |
| `SINK_MODE` or `--sink` | `inline` (default): the gateway also plays the warehouse. `external`: a separate loader (`tools/run_sink.py`) lands Kafka data in DuckDB. `external` needs Kafka | inline |
| `KAFKA_DISABLED` or `--no-kafka` | `1` = ignore all Kafka settings and run in file mode: **nothing is sent to your cluster**. Use it for practice runs | off |
| `KAFKA_EVENTS_TOPIC`, `KAFKA_MANIFEST_TOPIC` | Topic names | `clickstream-ingestion`, `clickstream-manifest` |
| `KAFKA_TIMEOUT_S` | Seconds to wait for Kafka before answering 503 | 5 |
| `SENTINEL_GATEWAY_URL`, `SENTINEL_ADMIN_TOKEN` | For the control tower: where the gateway is, and its token | local |

With no `ADMIN_TOKEN`, `/admin/*` answers **only requests from the gateway machine itself**. That is safe for a laptop, and it means a phone on Wi-Fi cannot run the Lab's admin buttons unless you set a token (or `OPEN_ADMIN=1` on a trusted network).

## 2. Path A: one laptop and a phone (recommended for the demo)
```bash
pip install -r requirements.txt
ADMIN_TOKEN=demo-token HOST=0.0.0.0 python gateway/server.py                       # terminal 1
SENTINEL_GATEWAY_URL=http://127.0.0.1:8080 SENTINEL_ADMIN_TOKEN=demo-token \
    streamlit run app.py                                                           # terminal 2
python tools/smoke_deployed.py --base http://127.0.0.1:8080 --admin-token demo-token --expect-admin-protected   # terminal 3
```
On the phone (same Wi-Fi): open `http://<laptop-ip>:8080`, go to **Lab**, paste `demo-token` into *Admin token*. If the page does not load, see section 8 (venue Wi-Fi often isolates devices; use a hotspot from the laptop or a tunnel).

## 3. Path B: Docker Compose (untested)
```bash
cp deploy/.env.example deploy/.env       # edit ADMIN_TOKEN
docker compose -f deploy/docker-compose.yml --env-file deploy/.env up --build
```
Gateway on `:8080`, control tower on `:8501`. Check Docker's licence terms and your laptop policy first.

## 4. Path C: a public demo (gateway on Render, control tower on Streamlit Community Cloud)
Use **synthetic data only**: anyone with the URL can post events using the demo keys.

1. **Gateway on Render.** New Web Service from your GitHub repo, or use `deploy/render.yaml`. Start command `python gateway/server.py`; set `ADMIN_TOKEN` (long, random), `MOBILE_QUOTA`.
2. **Control tower.** On Streamlit Community Cloud, deploy `app.py` and paste the contents of `.streamlit/secrets.toml.example` (with your real URL and token) into *Secrets*. In the **Live pipeline** tab the box *Read data from the gateway over HTTP* is ticked automatically.
3. Phone: open the Render URL, paste the admin token in the Lab.

**Render's free instance (per its documentation when checked):** it spins down after 15 minutes without inbound traffic and takes about a minute to wake; its filesystem is **wiped on every restart or redeploy**; Render may restart it at any time. What that means here: the event logs and the quota counters disappear when the service sleeps, so run the whole demo in one sitting, and **open the URL 2-3 minutes before you start** so it is awake. A restart mid-demo erases the story; keep the backup recording.

## 5. Test plan

### Level 1: automated (run on any machine with Python; Node is optional)
| Command | Expected |
|---|---|
| `python tests/test_contract.py` | 7/7 passed |
| `python tests/test_sentinel.py` | 24/24 passed |
| `python tests/test_live.py` | 13/13 passed |
| `python tests/test_sql.py` | 9/9 passed (SQLite always; DuckDB too if installed) |
| `python tests/test_deploy.py` | 7/7 passed: starts real gateway processes from environment variables |
| `python tests/smoke_ui.py` | UI smoke test passed |
| `node tests/explainer_smoke.js` | explainer smoke ok |

### Level 2: smoke test of the deployed URL
```bash
python tools/smoke_deployed.py --base https://<your-gateway> --admin-token <token> --expect-admin-protected
```
25 checks, about 10 seconds. It verifies: health, the phone app and contract are served, bad keys (401), bad ids (400), oversize (413), all four sources deliver, replays are ignored, id collisions are rejected (409), admin is protected, a burst over the quota is rate limited with `Retry-After`, **Sentinel finds every rejected event and names the rate limit**, and after raising the quota and replaying, nothing is missing. It leaves the test events in the logs (`--reset-after` wipes them). Exit code 0 means all passed.

### Level 3: acceptance on a real phone (about 10 minutes)
| # | Do | Expected | Pass? |
|---|---|---|---|
| 1 | Open the gateway URL on the phone | App loads; Lab shows **LIVE**, not SIMULATOR | |
| 2 | Offers tab, tap **Activate**; Order tab, place an order | Toast shown; Rewards shows points; Lab counters (200) rise | |
| 3 | Lab, **Scenario 1** | Status says about 42 of 100 purchases rejected (HTTP 429); Lab shows the 429 count | |
| 4 | Control tower, Live pipeline, Refresh | Incident *API gateway rate limit*; KPI **NOT_SAFE_TO_DECIDE**; audience **BLOCKED** | |
| 5 | Click **Approve: raise quota** | Success message | |
| 6 | Phone, **Replay undelivered** | Undelivered count returns to 0 | |
| 7 | Control tower, Refresh | Missing 0; KPI **SAFE_PASS**; audience no longer blocked | |
| 8 | Lab, **Scenario 2** | Schema Guardian lists type change, renamed field, missing field; repair preview shows before/after | |
| 9 | Lab, **Send campaign wave** (email) | Events accepted; no incident unless the campaign quota is lowered | |
| 10 | Turn the phone's Wi-Fi off, tap Activate, turn it on | The queued events deliver (or can be replayed) with no duplicates | |

## 6. Security checklist before the URL is shared
- [ ] **In Kafka mode, every event a client sends is written to your cluster with your credentials.** The phone app carries the demo API keys, so do not expose a Kafka-connected gateway to the internet or an untrusted network. For a shared URL set `API_KEYS_JSON` (and the matching keys in `mobile/index.html`) and use a Kafka key that can only write to the two topics.
- [ ] `ADMIN_TOKEN` is set and is long and random.
- [ ] Only synthetic data is used. Nothing from McDonald's systems.
- [ ] You accept that the demo API keys are inside the app. For a private deployment set `API_KEYS_JSON` and change `KEYS` in `mobile/index.html`.
- [ ] `MAX_ROWS` is set sensibly; the gateway answers 503 when it is reached.
- [ ] The admin token is not in the repo (use `deploy/.env` or the host's secret store, and the Streamlit *Secrets* box).
- [ ] You know how to tear it down (section 9).

## 7. Known limits
- Logs are files on one machine: a single gateway process, no replication, and on a free host no persistence.
- No TLS in the gateway itself: use a host or tunnel that terminates HTTPS if the phone browser or your policy requires it.
- Kafka, DuckDB and a real API gateway product are not wired in (see section 0).

## 8. Troubleshooting
| Symptom | Likely cause | Fix |
|---|---|---|
| Phone cannot open the URL | Wi-Fi isolates devices, firewall, or the gateway is bound to `127.0.0.1` | Start with `HOST=0.0.0.0`; allow the port in the laptop firewall; use a laptop hotspot or a tunnel |
| Lab says SIMULATOR | The page could not reach `/v1/stats` | Open it from the gateway URL, not as a file |
| Lab buttons do nothing or the toast says admin access is not allowed | `/admin/*` needs the token from a phone | Paste the token in the Lab, or set `OPEN_ADMIN=1` on a trusted LAN |
| Control tower: "Could not pull data" | Wrong URL or token, or the gateway is asleep | Check both; open `/healthz` first |
| Every request 401 | Keys changed with `API_KEYS_JSON` but the app still has the demo keys | Update `KEYS` in `mobile/index.html` |
| Many 429s in normal use | The quota is deliberately low (58/min) | Raise `MOBILE_QUOTA` or use Approve: raise quota |
| 503 from the gateway | `MAX_ROWS` reached | `POST /admin/reset` with the token |
| First request very slow on Render | Free instance was asleep | Open `/healthz` 2-3 minutes before the demo |
| Events vanished | Free host restarted | Expected on ephemeral disks; rerun the scenario |

## 9. Teardown
Delete the Render service and the Streamlit app; rotate or discard `ADMIN_TOKEN`; delete the Confluent Cloud cluster if you created one (it keeps billing after the trial).

## 10. Windows and managed-laptop notes
| Symptom | Cause | Fix |
|---|---|---|
| `OpenBLAS error: Memory allocation still failed after 10 retries, giving up`, then the app stops | numpy's math library reserves memory for every CPU thread; on some many-core or memory-limited Windows machines that fails | Fixed in the code (one thread). If you run an older copy: `set OPENBLAS_NUM_THREADS=1` (cmd) or `$env:OPENBLAS_NUM_THREADS="1"` (PowerShell) before `streamlit run app.py`. If it still stops, check free memory in Task Manager and send the last 20 lines of output |
| Streamlit shows a *Network URL* and anyone on your Wi-Fi can open it | Streamlit listens on all interfaces by default | `.streamlit/config.toml` now binds it to `127.0.0.1`. To show it to someone else deliberately, pass `--server.address 0.0.0.0` |
| Streamlit asks for an email on first run | Marketing sign-up and telemetry prompt | Leave it blank. `.streamlit/config.toml` turns telemetry off |
| The project folder is inside OneDrive | OneDrive syncs every file, including `local.env` (your API secret) and the log files the gateway writes | Keep secrets and data outside the synced folder: set `DATA_DIR` (and `--db` for DuckDB) to something like `C:\sentinel-data`. DuckDB documents extra caution for database files in shared directories because of its file locks |
