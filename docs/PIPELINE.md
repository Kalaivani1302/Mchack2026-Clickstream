# Run the full pipeline: front end → gateway → Kafka → DuckDB → screen

```
 front end                gateway                    Kafka (Confluent Cloud)            sink loader               DuckDB                  control tower
 phone app          ─►    checks keys, size, ids,    topic clickstream-ingestion  ─►   tools/run_sink.py   ─►    data/sentinel.duckdb  ─►   Live pipeline tab
 or the "Generate         quota; writes each         topic clickstream-manifest        reads over port 9092,     raw_events, kafka_log,      reads the database,
 data" panel              accepted event over        (the expected-events record)      lands rows with           manifest, gateway_          finds what is missing
                          HTTPS 443 (REST)                                              partition + offset        attempts, consent_log       and why
```
Who writes what: the **gateway** writes to Kafka and to its own control logs (every request it saw, consent). The **loader** is the only process that writes DuckDB. The **control tower** only reads it.

## 0. Once: check the two doors into Kafka
```bat
python tools\check_confluent.py --rest --create-topics      REM the gateway's door (HTTPS 443): expect 6 of 6 PASS
python tools\check_confluent.py                              REM the loader's door (port 9092): expect 7 of 7 PASS  (needs: pip install confluent-kafka)
pip install duckdb confluent-kafka
```
The loader must READ from Kafka, and Confluent Cloud documents no way to read over HTTPS, so it needs outbound **port 9092**. If the second check fails with a connection error, run the loader on a network that allows 9092 (home Wi-Fi, a cloud VM) or ask for the port to be opened. Everything else works without it.

## 1. Start three programs (three Command Prompt windows, each in the project folder)
| Window | Command | You should see |
|---|---|---|
| 1 gateway | `python gateway\server.py --sink external` | `kafka: REST https://pkc-...`, `sink: external` |
| 2 loader | `python tools\run_sink.py --db C:\sentinel-data\sentinel.duckdb` | a banner with Kafka, the DuckDB file and the gateway, then `running` |
| 3 control tower | `streamlit run app.py` | the page at http://localhost:8501 |

(The `--db` path outside OneDrive is a recommendation: see `docs/DEPLOY.md` section 10. Without `--db` it uses `data\sentinel.duckdb`.)

## 2. Generate data and watch it arrive
1. In the control tower open **Live pipeline**. Set **Data source** to **DuckDB** and type the same database path in **Database file**.
2. In **Generate data**, press **1 · Rate-limit story**. It sends about 480 history events and 100 purchases through the gateway.
3. Window 2 prints `loaded N events ...` within a second or two. Press **↻ Refresh**.
4. The line under the status shows the hops: *the gateway has written X events to Kafka · the loader has read Y of them*. When they match it says *caught up*.
5. You should see the rate-limit incident, conversion **NOT_SAFE_TO_DECIDE**, the audience **BLOCKED**.
6. Press **Approve: raise quota**, then **Replay N rejected events**, wait a second, **↻ Refresh**: nothing missing, **SAFE_PASS**.
7. Try **3 · Warehouse sink trouble**: the loader (not the gateway) now drops 20% and repeats 15% of events. After Refresh you get a sink incident with the Kafka offsets that never landed. **Approve: re-consume** asks the loader to re-read exactly those offsets from Kafka. Press **Clear sink faults** afterwards.
8. **Reset all data** clears the gateway's logs and the DuckDB tables. The Kafka topics keep their messages, but the loader ignores everything written before the reset.

The phone app works as a second front end: open http://127.0.0.1:8080 and use its Lab scenarios; the same events flow the same way.

## 3. Check each hop yourself
| Hop | How |
|---|---|
| Front end → gateway | The Generate data message (`accepted`, `rejected`); the gateway status line in the Live tab |
| Gateway → Kafka | Confluent console: **Topics → clickstream-ingestion → Messages**; `http://127.0.0.1:8080/v1/stats` shows `kafka.produced` |
| Kafka → DuckDB | Window 2 prints what it loaded; the pipeline line in the Live tab says *caught up* |
| DuckDB → screen | The grey line *DuckDB ... N events landed · M read from Kafka · ...* |
| In SQL | Stop the loader (Ctrl+C), then `python -c "import duckdb; c = duckdb.connect(r'C:\sentinel-data\sentinel.duckdb', read_only=True); print(c.sql('SELECT * FROM v_loss_incidents'))"` |

## 4. If something is wrong
| Symptom | Cause and fix |
|---|---|
| Live tab: "The gateway is not writing to Kafka" | The gateway is in file mode or has `--no-kafka`. Start it with `--sink external` and the `KAFKA_*` settings |
| "N are not in DuckDB yet: is run_sink.py running?" | The loader is stopped, or cannot reach Kafka. Look at window 2 |
| Loader: "Cannot reach ...:9092" | Port 9092 is blocked on this network (see section 0) |
| Loader prints `waiting: ... locked by another process` | Something else has the DuckDB file open for writing. Close it. Read with `read_only=True` |
| The screen says the database "has no tables yet" | The loader has not started, or points at a different file than **Database file** |
| Events appear in Kafka but not in DuckDB, and nothing is printed | The loader's consumer group already read them (it resumes where it stopped). Use `--group another-name` to read the topic again from the start |
| After **Reset all data**, old events reappear | Should not happen: the gateway publishes the exact Kafka offsets at reset and the loader skips below them. If it does, send me the loader's output |

## 5. What is verified, and what is not
- **Verified (automated):** the whole chain with an in-memory Kafka and SQLite: same findings as the file path, idempotent landing, a crash between database write and Kafka commit, bad messages to a dead-letter table, faults, re-consume, reset, a locked database, the loader command and the real-consumer adapter against stubs, and the control tower clicking every new button against the database.
- **Never run:** the loader against **real Kafka** (`confluent-kafka`) and **real DuckDB**. Their first run is yours.
- **Still synthetic:** the top figures and the tabs other than **Live pipeline** (Overview, the four modules, Copilot). They do not read your data yet.
