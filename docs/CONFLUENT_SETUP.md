# Connect to your Confluent Cloud cluster

## 0. Two ways into the same cluster
| | Native Kafka protocol | Kafka REST API |
|---|---|---|
| Address | Bootstrap server, port **9092** | REST endpoint, port **443** (HTTPS) |
| Can write | Yes | Yes (and gets back the partition and offset) |
| Can read messages | Yes | Not documented by Confluent for Cloud |
| Can manage topics | Yes | Yes |
| Library | `confluent-kafka` | none (standard library) |
| Firewalls | Port 9092 is often blocked on corporate networks | Port 443 is normally open |

Plan: the **gateway writes over REST** (works behind a firewall), and the **sink loader reads over the native protocol** (it must read). The loader can run on any machine that is allowed to reach port 9092.

## Where the credentials live: `local.env`
All secrets go in **one private file**, `local.env`, in the project folder next to `app.py`. The gateway, the control tower, `check_confluent.py` and `smoke_deployed.py` read it automatically. Real environment variables override it.

- It is listed in `.gitignore`. **Never commit it and never put it in a zip you share.** The project zip does not contain it; you receive it separately.
- A test (`tests/test_envfile.py`) fails if a Confluent-style secret ever appears anywhere else in the project tree.
- **Rotating the key** means editing two lines in this one file (`KAFKA_API_KEY`, `KAFKA_API_SECRET`). Nothing else changes.
- Start-up logs list setting *names* only, never values.

## 1. In the Confluent Cloud console
| Step | Where | What to do |
|---|---|---|
| REST endpoint | Cluster > Cluster settings | e.g. `https://pkc-xxxxx.us-east1.gcp.confluent.cloud:443` |
| Cluster id | Cluster overview | `lkc-...` |
| Bootstrap server | Cluster > Cluster settings | Copy it; it looks like `pkc-xxxxx.us-east1.gcp.confluent.cloud:9092` |
| API key | Cluster > API keys > Add key | Create a key scoped to **this cluster**, ideally for a **service account** that has only the permissions it needs (write to the two topics; read and a consumer group for the loader). A key with *Global* scope also works, but it carries your whole account's permissions, so avoid it. Copy the key and the secret now; the secret is shown once. **Never paste or upload the secret**; use environment variables. |
| Topics | Cluster > Topics | Create `clickstream-ingestion` (6 partitions) and `clickstream-manifest` (3 partitions). Keep retention at least a few days, because "re-consume the missing offsets" only works while the events are still in the topic. Or let the check below create them. |
| Cost | Billing & payment | Look at the credit balance and the projected cost. Delete the cluster when you finish. |

## 2. On your machine (secrets go in environment variables only)

**REST mode (HTTPS 443, no extra library):**
```bash
export KAFKA_REST_ENDPOINT=https://pkc-xxxxx.us-east1.gcp.confluent.cloud:443
export KAFKA_CLUSTER_ID=lkc-xxxxxx
export KAFKA_API_KEY=...
export KAFKA_API_SECRET=...
python tools/check_confluent.py --rest --create-topics      # expect 6 of 6 PASS; section 4 tells you whether port 9092 is open
```

**Native mode (port 9092):**
```bash
pip install confluent-kafka
export KAFKA_BOOTSTRAP=pkc-xxxxx.us-east1.gcp.confluent.cloud:9092
export KAFKA_API_KEY=...
export KAFKA_API_SECRET=...
python tools/check_confluent.py --create-topics
```
Windows PowerShell: `$env:KAFKA_BOOTSTRAP="..."`, and so on.

Expected: 7 checks, all PASS (REST mode: 6). The script never prints the secret. The PASS and FAIL lines are safe to share.

## 3. What each check proves
| Check | Proves |
|---|---|
| connect and authenticate | Your network reaches the cluster and the key works |
| topics exist | The topics are there (or were created) |
| produce one event and get a delivery report | Writing works, and you get the **partition and offset** (the evidence Sentinel reconciles on) |
| read it back by partition and offset | Reading works and a specific offset can be re-consumed (the "re-consume" fix) |
| offset watermarks readable | Sentinel can compare what is in Kafka with what landed in the warehouse |
| write to the manifest topic | The expected-events record has somewhere to go |

## 4. If it fails
| Message | Cause |
|---|---|
| Login failed | Wrong key or secret, or a Cloud/organisation key instead of a cluster key |
| Cannot reach the broker | Wrong bootstrap, VPN or proxy, or outbound port 9092 blocked |
| TLS problem | A corporate proxy intercepting the connection |
| Not allowed to use this topic | The key lacks permission for that topic |

## 5. Run the gateway against your cluster
```bash
export KAFKA_REST_ENDPOINT=https://pkc-xxxxx.us-east1.gcp.confluent.cloud:443
export KAFKA_CLUSTER_ID=lkc-xxxxxx
export KAFKA_API_KEY=...        # a key allowed to WRITE to both topics
export KAFKA_API_SECRET=...
ADMIN_TOKEN=demo-token python gateway/server.py       # the start-up line should say: kafka: REST https://... topic clickstream-ingestion
python tools/smoke_deployed.py --base http://127.0.0.1:8080 --admin-token demo-token --expect-admin-protected
```
Topics: events go to `clickstream-ingestion` (keyed by customer id), and a copy of each manifest row goes to `clickstream-manifest` (best effort; the gateway's own manifest file is what Sentinel reads today). Check the messages arrive in the console's **Topics > Messages** view.

**What happens when Kafka is slow or down:** the gateway answers **HTTP 503 with Retry-After** and does not mark the event accepted, so the phone retries the same event safely (the same id is never written twice). Sentinel reports these as *The gateway could not write the event to Kafka (HTTP 503)*.

**Still simulated:** the step from Kafka to the warehouse table. That needs the sink loader (native protocol, port 9092), which is the next piece.
