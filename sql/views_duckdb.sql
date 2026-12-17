-- =====================================================================================================
-- DuckDB views that need time arithmetic. Load AFTER schema.sql.
-- date_diff('millisecond', a, b) / 1000.0 = seconds from a to b. (tests/test_sql.py runs a translated copy on SQLite;
-- the DuckDB syntax itself was NOT executed by the author, because DuckDB could not be installed there.)
-- =====================================================================================================

-- landed | delayed | pending | missing, for every expected event
DROP VIEW IF EXISTS v_event_state;
CREATE VIEW v_event_state AS
SELECT e.*, cfg.grace_s, cfg.as_of,
       CASE
         WHEN e.landed_at IS NOT NULL AND e.landed_at <= cfg.as_of
              AND date_diff('millisecond', e.basis_ts, e.landed_at) / 1000.0 <= cfg.grace_s THEN 'landed'
         WHEN e.landed_at IS NOT NULL AND e.landed_at <= cfg.as_of THEN 'delayed'          -- arrived, but after the grace period
         WHEN e.landed_at IS NOT NULL THEN 'pending'                                       -- scheduled to land after as_of
         WHEN date_diff('millisecond', e.event_ts, cfg.as_of) / 1000.0 <= cfg.grace_s THEN 'pending'   -- not due yet
         ELSE 'missing'
       END AS state
FROM v_event_stages e CROSS JOIN recon_settings cfg;

-- Where each missing event was lost, and why
DROP VIEW IF EXISTS v_missing_events;
CREATE VIEW v_missing_events AS
SELECT s.event_id, s.source, s.event_type, s.channel, s.message_id, s.event_ts, s.user_id, s.order_id, s.amount, s.currency,
       CASE WHEN s.gw_ok = 0 THEN 'gateway' WHEN s.kafka_ok = 0 THEN 'kafka' ELSE 'warehouse' END AS stage_lost,
       CASE
         WHEN s.gw_ok = 0 AND s.last_status = 429 THEN 'RATE_LIMIT'
         WHEN s.gw_ok = 0 AND s.last_status = 413 THEN 'PAYLOAD_TOO_LARGE'
         WHEN s.gw_ok = 0 AND s.last_status = 400 THEN 'MALFORMED_PAYLOAD'
         WHEN s.gw_ok = 0 AND s.last_status = 401 THEN 'AUTH_FAILURE'
         WHEN s.gw_ok = 0 AND s.last_status IS NOT NULL THEN 'GATEWAY_REJECT_UNATTRIBUTED'
         WHEN s.gw_ok = 0 AND EXISTS (SELECT 1 FROM gateway_attempts g
                                      WHERE g.event_id IS NULL AND g.status IN (400, 413) AND g.source = s.source)
              THEN 'GATEWAY_REJECT_UNATTRIBUTED'                          -- rejected, but the gateway could not read the event id
         WHEN s.gw_ok = 0 THEN 'UNDELIVERED_IN_SDK_QUEUE'
         ELSE 'SINK_DROP'
       END AS cause_code
FROM v_event_state s
WHERE s.state = 'missing';

-- Incident groups: one row per source, stage and cause, with the order amount split by trust
DROP VIEW IF EXISTS v_loss_incidents;
CREATE VIEW v_loss_incidents AS
SELECT source, stage_lost, cause_code,
       COUNT(*)                                                              AS events,
       MIN(event_ts)                                                         AS first_event_ts,
       MAX(event_ts)                                                         AS last_event_ts,
       SUM(CASE WHEN event_type = 'order_completed' THEN 1 ELSE 0 END)       AS missing_orders,
       SUM(CASE WHEN event_type IN ('campaign_message_unsubscribed', 'campaign_message_complaint') THEN 1 ELSE 0 END) AS missing_opt_outs,   -- compliance risk
       SUM(CASE WHEN event_type = 'order_completed' AND source IN ('pos', 'loyalty_platform') THEN amount END) AS reporting_value_at_risk,  -- trusted sources only
       SUM(CASE WHEN event_type = 'order_completed' AND source NOT IN ('pos', 'loyalty_platform') THEN amount END) AS unverified_value
FROM v_missing_events
GROUP BY source, stage_lost, cause_code;

-- Missing events by channel: which channel's reporting is understated
DROP VIEW IF EXISTS v_missing_by_channel;
CREATE VIEW v_missing_by_channel AS
SELECT channel, event_type, cause_code, COUNT(*) AS events
FROM v_missing_events
WHERE channel IS NOT NULL
GROUP BY channel, event_type, cause_code;
