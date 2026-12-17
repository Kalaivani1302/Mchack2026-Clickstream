# Create and use the DuckDB database

## 0. What this gives you today, and what it does not
| Works now | Not built yet |
|---|---|
| One command creates **11 tables and 8 views** in a DuckDB file | The **sink loader** that fills the tables continuously from Kafka |
| It can hold the sample events, or a snapshot of what the gateway has logged | **Sentinel's screens reading from DuckDB**: the control tower still reads the gateway's log files |
| You can query losses, channels, consent and loyalty with plain SQL | |

So today DuckDB is a queryable copy of the data model. Refresh it whenever you want a new snapshot.

**Not verified:** the DuckDB-specific parts (the views that use `date_diff`) have not run on DuckDB itself, because DuckDB could not be installed where this was written. The script checks every table and view and names the exact statement if one fails. If anything fails on your first run, send me the message.

## 1. Install
```bash
pip install duckdb                  # or: pip install -r requirements-kafka.txt
python -c "import duckdb; print(duckdb.__version__)"      # expect 1.0 or newer
```
Optional: the DuckDB command-line shell is a separate download from duckdb.org.

## 2. Create the database
```bash
python tools/create_duckdb.py                       # empty database: data/sentinel.duckdb
python tools/create_duckdb.py --load-samples        # plus the 22 sample events (good for a first look)
python tools/create_duckdb.py --load-live           # plus what the gateway logged in data/live
python tools/create_duckdb.py --recreate --load-samples     # delete the file first, then rebuild
python tools/create_duckdb.py --db other/place.duckdb       # a different file
```
Safe to re-run. Tables use `IF NOT EXISTS`, views are dropped and recreated, and `--load-*` replaces the rows in the tables it loads.

Expected end of the output with `--load-samples`:
```
4. Self-check ...
   11 tables and 8 views are present and queryable
Rows now: manifest 22, gateway_attempts 23, kafka_log 19, raw_events 18, bronze_events 15, quarantine 2, consent_log 4, ...
```

## 3. Look inside
```python
import duckdb
con = duckdb.connect("data/sentinel.duckdb", read_only=True)
print(con.sql("SELECT * FROM v_loss_incidents"))
```
Or in the shell: `duckdb data/sentinel.duckdb`. SQL tools that support DuckDB files (DBeaver is one; check its current DuckDB driver) can open the same file.

## 4. Useful queries (each was run on the sample data)
| Question | SQL |
|---|---|
| What is missing, and why? | `SELECT source, stage_lost, cause_code, events FROM v_loss_incidents ORDER BY events DESC;` |
| Which channels are affected? | `SELECT channel, event_type, cause_code, events FROM v_missing_by_channel;` |
| Campaign funnel per channel | `SELECT channel, sent, delivered, failed, opened, clicked, unsubscribed FROM v_campaign_channel_funnel;` |
| Everything that did not land | `SELECT source, event_type, state FROM v_event_state WHERE state <> 'landed';` |
| Consent right now | `SELECT user_id, status FROM v_current_consent;` |
| Orders and their points | `SELECT order_id, credits, points_credited, points_expected FROM v_loyalty_orders;` |
| Why were events quarantined? | `SELECT reason_code, field, COUNT(*) FROM quarantine GROUP BY reason_code, field;` |
| A channel-specific attribute (DuckDB JSON function, not run here) | `SELECT event_id, json_extract_string(attributes, '$.email_type') FROM bronze_events WHERE event_type = 'campaign_message_sent';` |

On the sample data the first query returns five incident groups: two rate limits (mobile app, campaign platform), two sink drops (one of them a lost unsubscribe) and one unattributable gateway rejection.

## 5. The one-writer rule
DuckDB lets **one process write** a database file, or several processes **read** it, but not both at once.
- Run `create_duckdb.py` while nothing else has the file open.
- When the sink loader exists it will be the only writer; give readers `read_only=True`, or have the loader write Parquet files that you query.
- If you see *Could not set lock on file*, another process has it open: close it and retry. The script prints this explanation itself.

## 6. Reset, copy, back up
The database is one file. Copy it to back it up; `--recreate` deletes it and builds a fresh one.

## 7. Troubleshooting
| Message | Cause and fix |
|---|---|
| `DuckDB is not installed` | `pip install duckdb` |
| *Could not set lock on file* | Another process has the file open (see section 5) |
| `FAILED: ... in statement: CREATE VIEW ...` | A DuckDB syntax or version difference: send me the whole message. The statement is named, so it is a one-line fix |
| A view returns no rows | The tables are empty: add `--load-samples` or `--load-live` |
| `--load-live` shows 0 rows | The gateway has not logged anything yet, or `data/live` is the wrong folder: pass `--load-live PATH` |
