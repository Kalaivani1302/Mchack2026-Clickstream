-- =====================================================================================================
-- Sentinel data model (DuckDB). Portable subset: this file also runs unchanged on SQLite for testing.
-- Naming: kafka_partition / kafka_offset (not partition / offset, which are SQL keywords).
-- Timestamps are UTC, stored as TIMESTAMP (no zone). Payloads are JSON text; use json_extract_string() on them.
-- =====================================================================================================

-- ---- settings for reconciliation (one row) ---------------------------------------------------------
CREATE TABLE IF NOT EXISTS recon_settings (
    grace_s   INTEGER   NOT NULL,          -- how long after gateway acceptance an event may take to land
    as_of     TIMESTAMP NOT NULL           -- "now" for the reconciliation (lets you replay a past moment)
);

-- ---- 1. EXPECTED: what each source says it generated (the manifest) ---------------------------------
CREATE TABLE IF NOT EXISTS manifest (
    event_id     BIGINT    PRIMARY KEY,    -- 16 decimal digits, created by the source when the event happens; kept on retries (a string on the wire)
    source       VARCHAR   NOT NULL,       -- mobile_app | pos | loyalty_platform | campaign_platform (set by the gateway from the API key)
    event_type   VARCHAR   NOT NULL,       -- see docs/EVENT_CATALOG.md (19 event types)
    event_ts     TIMESTAMP NOT NULL,       -- when it happened at the source
    user_id      VARCHAR,                  -- pseudonymous customer id; no contact details
    region       VARCHAR,                  -- US | CA, selects the consent policy
    amount       DOUBLE,                   -- INTENDED order amount (orders only). Trusted only if the source is trusted.
    currency     VARCHAR,
    order_id     VARCHAR,                  -- order, or the order a loyalty credit belongs to
    offer_id     VARCHAR,
    campaign_id  VARCHAR,
    channel      VARCHAR,                  -- campaign channel (email, push, sms, ...) or ordering channel (in_app, pos, ...)
    message_id   VARCHAR,
    reported_at  TIMESTAMP                 -- when the manifest row was received (optional)
);

-- ---- 2. GATEWAY: every request outcome, per event id when the gateway could read it ------------------
CREATE TABLE IF NOT EXISTS gateway_attempts (
    request_id   VARCHAR   NOT NULL,
    event_id     BIGINT,                   -- NULL when the body could not be parsed (400) or was too large to read (413)
    event_type   VARCHAR,
    source       VARCHAR,
    status       INTEGER   NOT NULL CHECK (status BETWEEN 100 AND 599),   -- 200, 400, 401, 409, 413, 429
    note         VARCHAR,                  -- accepted | duplicate_ignored | backfill
    attempt_ts   TIMESTAMP NOT NULL
);

-- ---- 3. KAFKA: where each accepted event sits in the topic -------------------------------------------
CREATE TABLE IF NOT EXISTS kafka_log (
    kafka_topic      VARCHAR   NOT NULL DEFAULT 'clickstream-ingestion',
    kafka_partition  INTEGER   NOT NULL,
    kafka_offset     BIGINT    NOT NULL,
    event_id         BIGINT    NOT NULL,
    event_type       VARCHAR,
    source           VARCHAR,
    user_id          VARCHAR,
    kafka_ts         TIMESTAMP,            -- broker timestamp
    PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)
);

-- ---- 4. WAREHOUSE LANDING ("raw"): exactly what the sink loader wrote, duplicates included ------------
CREATE TABLE IF NOT EXISTS raw_events (
    landing_id       VARCHAR   PRIMARY KEY,   -- '<partition>-<offset>'; a redelivery gets a different id ('...-r')
    kafka_topic      VARCHAR   NOT NULL DEFAULT 'clickstream-ingestion',
    kafka_partition  INTEGER   NOT NULL,
    kafka_offset     BIGINT    NOT NULL,
    event_id         BIGINT    NOT NULL,
    source           VARCHAR,
    event_type       VARCHAR   NOT NULL,
    channel          VARCHAR,                 -- copied from the payload for easy slicing
    event_ts         TIMESTAMP NOT NULL,
    user_id          VARCHAR,
    region           VARCHAR,
    schema_version   INTEGER,
    payload          VARCHAR,                 -- the event payload as JSON text, never altered
    landed_at        TIMESTAMP NOT NULL
);

-- ---- 5. BRONZE: validated and de-duplicated by event_id. No free text, no direct identifiers. --------
CREATE TABLE IF NOT EXISTS bronze_events (
    event_id      BIGINT    PRIMARY KEY,
    source        VARCHAR   NOT NULL,
    event_type    VARCHAR   NOT NULL,
    event_ts      TIMESTAMP NOT NULL,
    user_id       VARCHAR,
    region        VARCHAR,
    offer_id      VARCHAR,
    campaign_id   VARCHAR,
    message_id    VARCHAR,
    variant_id    VARCHAR,
    audience_id   VARCHAR,
    journey_id    VARCHAR,
    locale        VARCHAR,
    placement     VARCHAR,
    order_id      VARCHAR,
    order_total   DOUBLE,
    currency      VARCHAR,
    store_id      VARCHAR,
    channel       VARCHAR,                    -- campaign channel for campaign/offer events; ordering channel for orders
    items_count   INTEGER,
    points        INTEGER,
    ledger_id     VARCHAR,
    tier          VARCHAR,
    app_version   VARCHAR,
    device_id     VARCHAR,
    attributes    VARCHAR,                    -- every other (channel-specific) attribute as JSON, e.g. {"email_type":"promotional"}
    healed        BOOLEAN   DEFAULT FALSE,    -- true if an approved repair was applied before it passed validation
    validated_at  TIMESTAMP
);

-- ---- 6. QUARANTINE: events that failed validation; originals preserved for approved repair ------------
CREATE TABLE IF NOT EXISTS quarantine (
    event_id        BIGINT    PRIMARY KEY,
    source          VARCHAR,
    event_type      VARCHAR,
    event_ts        TIMESTAMP,
    user_id         VARCHAR,
    region          VARCHAR,
    reason_code     VARCHAR   NOT NULL,       -- TYPE_CHANGE | ENUM_VIOLATION | MISSING_REQUIRED | CHANNEL_MISMATCH | MALFORMED
    field           VARCHAR,
    detail          VARCHAR,
    errors          VARCHAR,                  -- every error found, as JSON: [["TYPE_CHANGE","order_total"], ...]
    app_version     VARCHAR,
    fix_mode        VARCHAR,                  -- coerce | extend_enum | rename | upstream_fix
    payload         VARCHAR,                  -- the original payload, as JSON text
    status          VARCHAR   DEFAULT 'open', -- open | repaired | escalated
    quarantined_at  TIMESTAMP
);

-- ---- 7. CONSENT HISTORY: append-only, effective-dated ------------------------------------------------
CREATE TABLE IF NOT EXISTS consent_log (
    user_id       VARCHAR   NOT NULL,
    region        VARCHAR,
    purpose       VARCHAR   NOT NULL,         -- marketing_email | analytics | ad_targeting
    status        VARCHAR   NOT NULL CHECK (status IN ('granted', 'withdrawn')),
    effective_at  TIMESTAMP NOT NULL,
    recorded_at   TIMESTAMP,
    PRIMARY KEY (user_id, purpose, effective_at)
);

-- ---- 8. DEAD LETTER: messages the loader could not decode (never dropped silently) -------------------
CREATE TABLE IF NOT EXISTS dead_letter (
    kafka_topic      VARCHAR   NOT NULL,
    kafka_partition  INTEGER   NOT NULL,
    kafka_offset     BIGINT    NOT NULL,
    raw_value        VARCHAR,
    error            VARCHAR,
    received_at      TIMESTAMP,
    PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)
);

-- ---- 9. LOADER STATE: how far the sink loader has read the gateway's control logs (so a restart never loads a row twice) ----
CREATE TABLE IF NOT EXISTS loader_state (
    name   VARCHAR PRIMARY KEY,
    value  BIGINT  NOT NULL
);

-- ---- 10. TRUST HISTORY: one row per source per monitor run (drives the trend chart and the gate) -------------
CREATE TABLE IF NOT EXISTS trust_history (
    ts          TIMESTAMP NOT NULL,
    source      VARCHAR   NOT NULL,           -- a source name, or 'overall'
    score       DOUBLE    NOT NULL,
    status      VARCHAR   NOT NULL,           -- GREEN | AMBER | RED
    components  VARCHAR                       -- JSON: completeness, validity, privacy, consent
);

-- ---- 11. ALERTS raised by the monitor agent (one open alert per signature) ---------------------------------
CREATE TABLE IF NOT EXISTS alerts (
    alert_id    VARCHAR   PRIMARY KEY,
    ts          TIMESTAMP NOT NULL,
    severity    VARCHAR,                      -- HIGH | MEDIUM | LOW
    kind        VARCHAR,                      -- INCIDENT | TRUST | DRIFT | PII | KPI
    title       VARCHAR,
    detail      VARCHAR,                      -- JSON evidence
    signature   VARCHAR   NOT NULL,
    status      VARCHAR   NOT NULL,           -- open | acknowledged | resolved
    acked_by    VARCHAR,
    acked_at    TIMESTAMP
);

-- ---- 12. APPROVAL QUEUE: agents PROPOSE, a person decides; nothing runs without approval ------------------
CREATE TABLE IF NOT EXISTS proposed_actions (
    action_id    VARCHAR   PRIMARY KEY,
    ts           TIMESTAMP NOT NULL,
    kind         VARCHAR   NOT NULL,          -- raise_quota | reconsume | schema_fix | export_audience | dsar_delete
    title        VARCHAR,
    params       VARCHAR,                     -- JSON
    rationale    VARCHAR,
    proposed_by  VARCHAR,
    status       VARCHAR   NOT NULL,          -- PROPOSED | APPROVED | REJECTED | FAILED
    decided_by   VARCHAR,
    decided_at   TIMESTAMP,
    result       VARCHAR                      -- JSON
);

-- ---- 13. DATA-SUBJECT SUPPRESSION: erased subjects (hashed) are never loaded or exported again ------------
CREATE TABLE IF NOT EXISTS suppressed_subjects (
    subject_hash   VARCHAR   PRIMARY KEY,
    suppressed_at  TIMESTAMP,
    reason         VARCHAR
);

-- ---- 14. AUDIENCE EXPORTS (who was released, for which purpose): erasure requests must reach these too ----
CREATE TABLE IF NOT EXISTS audience_exports (
    export_id  VARCHAR   NOT NULL,
    ts         TIMESTAMP NOT NULL,
    audience   VARCHAR,
    purpose    VARCHAR,
    region     VARCHAR,
    user_id    VARCHAR   NOT NULL
);

-- ---- 15. APPROVED SCHEMA REPAIRS, replayed on every load so a repair survives restarts --------------------
CREATE TABLE IF NOT EXISTS schema_fixes (
    fix_id       VARCHAR   PRIMARY KEY,
    ts           TIMESTAMP NOT NULL,
    event_type   VARCHAR,
    field        VARCHAR,
    action       VARCHAR,
    params       VARCHAR,                     -- JSON of the whole fix proposal
    approved_by  VARCHAR
);

-- ---- PLANNED (not used by the current code) ------------------------------------------------------------
-- 9. Windowed audit counts per stage, for high-volume clickstream ("scale mode").
CREATE TABLE IF NOT EXISTS audit_windows (
    window_start   TIMESTAMP NOT NULL,        -- event-time window
    window_s       INTEGER   NOT NULL,        -- 60, 600, ...
    stage          VARCHAR   NOT NULL,        -- emitted | gateway | kafka | landed
    source         VARCHAR   NOT NULL,
    event_type     VARCHAR   NOT NULL,
    app_version    VARCHAR   NOT NULL DEFAULT '',
    region         VARCHAR   NOT NULL DEFAULT '',
    event_count    BIGINT    NOT NULL,
    id_hash_sum    HUGEINT,                   -- sum of a 64-bit hash of every event_id: catches loss+duplicate swaps
    PRIMARY KEY (window_start, window_s, stage, source, event_type, app_version, region)
);
-- 16. Human actions: approvals, exports, overrides, deletions (subjects stored as hashes).
CREATE TABLE IF NOT EXISTS action_audit (
    action_ts     TIMESTAMP NOT NULL,
    action        VARCHAR   NOT NULL,
    actor         VARCHAR,
    subject_hash  VARCHAR,
    detail        VARCHAR                     -- JSON
);

-- =====================================================================================================
-- VIEWS (portable): one row per EXPECTED event, with presence at every hop
-- =====================================================================================================
DROP VIEW IF EXISTS v_event_stages;
CREATE VIEW v_event_stages AS
SELECT m.event_id, m.source, m.event_type, m.event_ts, m.user_id, m.region, m.amount, m.currency, m.order_id, m.offer_id, m.channel, m.message_id,
       CASE WHEN a.event_id IS NULL THEN 0 ELSE 1 END AS gw_ok,
       a.accepted_at,
       s.last_status,
       CASE WHEN k.event_id IS NULL THEN 0 ELSE 1 END AS kafka_ok,
       w.landed_at,
       COALESCE(w.landing_rows, 0) AS landing_rows,
       COALESCE(a.accepted_at, m.event_ts) AS basis_ts        -- lateness is measured from gateway acceptance
FROM manifest m
LEFT JOIN (SELECT event_id, MIN(attempt_ts) AS accepted_at
           FROM gateway_attempts WHERE status = 200 GROUP BY event_id) a ON a.event_id = m.event_id
LEFT JOIN (SELECT event_id, status AS last_status
           FROM (SELECT event_id, status,
                        ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY attempt_ts DESC, request_id DESC) AS rn
                 FROM gateway_attempts WHERE event_id IS NOT NULL) t
           WHERE rn = 1) s ON s.event_id = m.event_id
LEFT JOIN (SELECT DISTINCT event_id FROM kafka_log) k ON k.event_id = m.event_id
LEFT JOIN (SELECT event_id, MIN(landed_at) AS landed_at, COUNT(DISTINCT landing_id) AS landing_rows
           FROM raw_events GROUP BY event_id) w ON w.event_id = m.event_id;

-- Latest consent per customer and purpose, as of recon_settings.as_of
DROP VIEW IF EXISTS v_current_consent;
CREATE VIEW v_current_consent AS
SELECT user_id, purpose, status, effective_at
FROM (SELECT c.user_id, c.purpose, c.status, c.effective_at,
             ROW_NUMBER() OVER (PARTITION BY c.user_id, c.purpose ORDER BY c.effective_at DESC) AS rn
      FROM consent_log c CROSS JOIN recon_settings cfg
      WHERE c.effective_at <= cfg.as_of) t
WHERE rn = 1;

-- Every landed member order with how many points credits it has (expect exactly one)
DROP VIEW IF EXISTS v_loyalty_orders;
CREATE VIEW v_loyalty_orders AS
SELECT o.order_id, o.user_id, o.order_total,
       COUNT(c.event_id) AS credits,
       COALESCE(SUM(c.points), 0) AS points_credited,
       -- 1 point per currency unit, rounded DOWN (DuckDB's CAST rounds to nearest, so correct it)
       CAST(o.order_total AS INTEGER) - CASE WHEN CAST(o.order_total AS INTEGER) > o.order_total THEN 1 ELSE 0 END AS points_expected
FROM bronze_events o
LEFT JOIN bronze_events c ON c.event_type = 'loyalty_points_credited' AND c.order_id = o.order_id
WHERE o.event_type = 'order_completed' AND o.user_id IS NOT NULL
GROUP BY o.order_id, o.user_id, o.order_total;

-- Campaign funnel per campaign and channel, from validated events (the basis of delivery, open and click rates)
DROP VIEW IF EXISTS v_campaign_channel_funnel;
CREATE VIEW v_campaign_channel_funnel AS
SELECT campaign_id, channel,
       SUM(CASE WHEN event_type = 'campaign_audience_assigned'  THEN 1 ELSE 0 END) AS assigned,
       SUM(CASE WHEN event_type = 'campaign_message_suppressed' THEN 1 ELSE 0 END) AS suppressed,
       SUM(CASE WHEN event_type = 'campaign_message_sent'       THEN 1 ELSE 0 END) AS sent,
       SUM(CASE WHEN event_type = 'campaign_message_delivered'  THEN 1 ELSE 0 END) AS delivered,
       SUM(CASE WHEN event_type = 'campaign_message_failed'     THEN 1 ELSE 0 END) AS failed,
       SUM(CASE WHEN event_type = 'campaign_message_opened'     THEN 1 ELSE 0 END) AS opened,
       SUM(CASE WHEN event_type = 'campaign_message_clicked'    THEN 1 ELSE 0 END) AS clicked,
       SUM(CASE WHEN event_type = 'campaign_message_dismissed'  THEN 1 ELSE 0 END) AS dismissed,
       SUM(CASE WHEN event_type = 'campaign_message_unsubscribed' THEN 1 ELSE 0 END) AS unsubscribed,
       SUM(CASE WHEN event_type = 'campaign_message_complaint'  THEN 1 ELSE 0 END) AS complaints
FROM bronze_events
WHERE event_type LIKE 'campaign\_%' ESCAPE '\'
GROUP BY campaign_id, channel;
