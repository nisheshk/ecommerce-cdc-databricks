-- ============================================================================
-- Silver joins (SPEC.md build order step 5: JN-01 to JN-11, LA-07).
-- Covers both join families:
--   1. Stream-static (orders x customers_scd2):
--      - orders_enriched_inner    : INNER JOIN (JN-01 baseline, JN-02 early facts lost)
--      - orders_enriched_left     : LEFT JOIN  (JN-03 early facts kept as NULL,
--                                   JN-11 uses current dimension at processing time)
--      - ops.orphan_orders        : unmatched orders routed for alerting/replay (JN-10)
--      - orders_enriched_repaired : Materialized View repairing early facts (JN-04)
--                                   with point-in-time SCD2 province/tier (JN-11)
--   2. Stream-stream (clicks x orders):
--      - click_to_order           : INNER JOIN with 1m/10m watermarks & 30m bound
--                                   (JN-06 match, JN-07 late eviction, LA-07 min watermark)
--      - click_to_order_left      : LEFT OUTER JOIN with the same watermarks & bound
--                                   (JN-08 delayed NULL-padded emission after watermark)
--
-- PII (GV-04, de-pii-management): joined order tables carry customer_email_hash
-- (pseudonymous) instead of raw name/email/phone/address; regional access stays
-- enforced via WITH ROW FILTER ecom_lab.ops.province_filter ON (province) so it
-- survives full refreshes (GV-03).
--
-- Column comments + UC tags live in silver_tags.sql (re-run after full refresh).
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Append-only streaming inputs for joins
-- (silver.orders is an AUTO CDC SCD1 target, so downstream streams read
-- orders_flat filtered to initial order placements op IN ('c', 'r') instead.)
-- ----------------------------------------------------------------------------
CREATE TEMPORARY VIEW orders_placed AS
SELECT
  order_id,
  customer_id,
  items,
  total,
  status,
  order_ts,
  province,
  data_quality_flag,
  _ingest_ts,
  _source_file
FROM STREAM(orders_flat)
WHERE op IN ('c', 'r');

CREATE TEMPORARY VIEW clicks_checkout AS
SELECT
  event_id,
  session_id,
  customer_id,                   -- [PII: PSEUDONYMOUS_ID - LOW]
  product_id,
  event_ts,
  device
FROM STREAM(ecom_lab.silver.clicks)
WHERE event_type = 'checkout'
  AND customer_id IS NOT NULL;

-- ----------------------------------------------------------------------------
-- 1a. Stream-static INNER JOIN: orders x current customers_scd2 (JN-01, JN-02)
-- Early-arriving orders whose customer has not landed yet are dropped forever.
-- ----------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE ecom_lab.silver.orders_enriched_inner
COMMENT 'Stream-static INNER JOIN of placed orders with current customers_scd2 (JN-01, JN-02; drops early-arriving facts) - CONTAINS PII: customer_email_hash'
TBLPROPERTIES (
  'quality' = 'silver',
  'domain' = 'ecommerce',
  'contains_pii' = 'true',
  'pii_columns' = 'customer_email_hash',
  'delta.enableChangeDataFeed' = 'true',
  'delta.enableRowTracking' = 'true'
)
CLUSTER BY AUTO
WITH ROW FILTER ecom_lab.ops.province_filter ON (province)
AS SELECT
  o.order_id,
  o.customer_id,
  o.items,
  o.total,
  o.status,
  o.order_ts,
  o.province,
  c.province AS customer_province,
  c.loyalty_tier AS customer_loyalty_tier,
  c.email_hash AS customer_email_hash,       -- [PII: PSEUDONYMOUS_ID - LOW]
  o.data_quality_flag,
  current_timestamp() AS audit_timestamp,
  'silver_stream_static_inner' AS source_system
FROM STREAM(orders_placed) o
INNER JOIN ecom_lab.silver.customers_scd2 c
  ON o.customer_id = c.customer_id
 AND c.__END_AT IS NULL;

-- ----------------------------------------------------------------------------
-- 1b. Stream-static LEFT JOIN: orders x current customers_scd2 (JN-03, JN-11)
-- Keeps early-arriving facts and orphans with NULL customer columns (never
-- auto-refilled). Uses the customer's current province at processing time.
-- ----------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE ecom_lab.silver.orders_enriched_left
COMMENT 'Stream-static LEFT JOIN of placed orders with current customers_scd2 (JN-03 keeps early facts with NULLs, JN-11 current-state join) - CONTAINS PII: customer_email_hash'
TBLPROPERTIES (
  'quality' = 'silver',
  'domain' = 'ecommerce',
  'contains_pii' = 'true',
  'pii_columns' = 'customer_email_hash',
  'delta.enableChangeDataFeed' = 'true',
  'delta.enableRowTracking' = 'true'
)
CLUSTER BY AUTO
WITH ROW FILTER ecom_lab.ops.province_filter ON (province)
AS SELECT
  o.order_id,
  o.customer_id,
  o.items,
  o.total,
  o.status,
  o.order_ts,
  o.province,
  c.province AS customer_province,
  c.loyalty_tier AS customer_loyalty_tier,
  c.email_hash AS customer_email_hash,       -- [PII: PSEUDONYMOUS_ID - LOW]
  o.data_quality_flag,
  current_timestamp() AS audit_timestamp,
  'silver_stream_static_left' AS source_system
FROM STREAM(orders_placed) o
LEFT JOIN ecom_lab.silver.customers_scd2 c
  ON o.customer_id = c.customer_id
 AND c.__END_AT IS NULL;

-- ----------------------------------------------------------------------------
-- 1c. Orphan & early-arriving orders queue (JN-10)
-- Captures orders with no matching current customer when ingested so missing
-- dimensions (early facts or permanent orphans >= 900000) are visible in ops.
-- ----------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE ecom_lab.ops.orphan_orders
COMMENT 'Orders arriving with no matching current customer in silver.customers_scd2 (early-arriving facts and permanent orphans, JN-10)'
TBLPROPERTIES (
  'quality' = 'silver',
  'domain' = 'ecommerce',
  'delta.enableRowTracking' = 'true'
)
CLUSTER BY AUTO
AS SELECT
  o.order_id,
  o.customer_id,
  o.total,
  o.status,
  o.order_ts,
  o.province,
  o._ingest_ts,
  o._source_file,
  current_timestamp() AS audit_timestamp,
  'silver_orphan_check' AS source_system
FROM STREAM(orders_placed) o
LEFT JOIN ecom_lab.silver.customers_scd2 c
  ON o.customer_id = c.customer_id
 AND c.__END_AT IS NULL
WHERE c.customer_id IS NULL;

-- ----------------------------------------------------------------------------
-- 1d. Repaired & point-in-time orders enrichment (JN-04 + JN-11)
-- Materialized View recomputing silver.orders against silver.customers_scd2:
--   - POINT_IN_TIME       : matched the exact SCD2 version active at order_ts (JN-11)
--   - EARLY_FACT_REPAIRED : order arrived before the customer's first version;
--                           repaired using version 1 once the customer landed (JN-04)
--   - ORPHAN              : customer never arrived in customers_scd2 (JN-10)
-- ----------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW ecom_lab.silver.orders_enriched_repaired
COMMENT 'Point-in-time SCD2 enrichment of silver.orders that automatically repairs early-arriving facts once their customer lands (JN-04, JN-11) - CONTAINS PII: customer_email_hash'
TBLPROPERTIES (
  'quality' = 'silver',
  'domain' = 'ecommerce',
  'contains_pii' = 'true',
  'pii_columns' = 'customer_email_hash',
  'delta.enableChangeDataFeed' = 'true'
)
CLUSTER BY AUTO
WITH ROW FILTER ecom_lab.ops.province_filter ON (province)
AS WITH ranked_customers AS (
  SELECT
    customer_id,
    province,
    loyalty_tier,
    email_hash,
    __START_AT,
    __END_AT,
    ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY __START_AT) AS version_num
  FROM ecom_lab.silver.customers_scd2
)
SELECT
  o.order_id,
  o.customer_id,
  o.items,
  o.total,
  o.status,
  o.order_ts,
  o.province,
  COALESCE(pit.province, first_v.province) AS customer_province,
  COALESCE(pit.loyalty_tier, first_v.loyalty_tier) AS customer_loyalty_tier,
  COALESCE(pit.email_hash, first_v.email_hash) AS customer_email_hash, -- [PII: PSEUDONYMOUS_ID - LOW]
  CASE
    WHEN pit.customer_id IS NOT NULL THEN 'POINT_IN_TIME'
    WHEN first_v.customer_id IS NOT NULL THEN 'EARLY_FACT_REPAIRED'
    ELSE 'ORPHAN'
  END AS join_status,
  o.data_quality_flag,
  current_timestamp() AS audit_timestamp,
  'silver_repaired_join' AS source_system
FROM ecom_lab.silver.orders o
LEFT JOIN ranked_customers pit
  ON o.customer_id = pit.customer_id
 AND o.order_ts >= pit.__START_AT
 AND (pit.__END_AT IS NULL OR o.order_ts < pit.__END_AT)
LEFT JOIN ranked_customers first_v
  ON o.customer_id = first_v.customer_id
 AND first_v.version_num = 1
 AND pit.customer_id IS NULL;

-- ----------------------------------------------------------------------------
-- 2a. Stream-stream INNER JOIN: checkout clicks -> orders within 30m
-- (JN-06 within bound, JN-07 late eviction, LA-07 min global watermark)
-- ----------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE ecom_lab.silver.click_to_order
COMMENT 'Stream-stream INNER JOIN matching checkout clicks (1m watermark) to placed orders (10m watermark) within 30 minutes (JN-06, JN-07, LA-07) - CONTAINS PII: customer_id'
TBLPROPERTIES (
  'quality' = 'silver',
  'domain' = 'ecommerce',
  'contains_pii' = 'true',
  'pii_columns' = 'customer_id',
  'delta.enableChangeDataFeed' = 'true',
  'delta.enableRowTracking' = 'true'
)
CLUSTER BY AUTO
WITH ROW FILTER ecom_lab.ops.province_filter ON (province)
AS SELECT
  c.event_id AS click_event_id,
  c.session_id,
  c.customer_id,                                       -- [PII: PSEUDONYMOUS_ID - LOW]
  c.product_id AS clicked_product_id,
  c.device,
  c.event_ts AS click_ts,
  o.order_id,
  o.order_ts,
  o.total AS order_total,
  o.province,
  CAST(unix_timestamp(o.order_ts) - unix_timestamp(c.event_ts) AS BIGINT) AS seconds_to_order,
  current_timestamp() AS audit_timestamp,
  'silver_stream_stream_inner' AS source_system
FROM STREAM(clicks_checkout) WATERMARK event_ts DELAY OF INTERVAL 1 MINUTE AS c
INNER JOIN STREAM(orders_placed) WATERMARK order_ts DELAY OF INTERVAL 10 MINUTES AS o
  ON c.customer_id = o.customer_id
 AND o.order_ts >= c.event_ts
 AND o.order_ts <= c.event_ts + INTERVAL 30 MINUTES;

-- ----------------------------------------------------------------------------
-- 2b. Stream-stream LEFT OUTER JOIN: checkout clicks -> orders within 30m
-- (JN-08: unmatched checkouts emit NULL-padded rows only after global
-- watermark passes click_ts + 30 minutes; no province row filter because
-- unmatched checkouts have NULL order province)
-- ----------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE ecom_lab.silver.click_to_order_left
COMMENT 'Stream-stream LEFT OUTER JOIN of checkout clicks (1m watermark) to placed orders (10m watermark) within 30 minutes; emits unmatched checkouts after watermark (JN-08, LA-07) - CONTAINS PII: customer_id'
TBLPROPERTIES (
  'quality' = 'silver',
  'domain' = 'ecommerce',
  'contains_pii' = 'true',
  'pii_columns' = 'customer_id',
  'delta.enableChangeDataFeed' = 'true',
  'delta.enableRowTracking' = 'true'
)
CLUSTER BY AUTO
AS SELECT
  c.event_id AS click_event_id,
  c.session_id,
  c.customer_id,                                       -- [PII: PSEUDONYMOUS_ID - LOW]
  c.product_id AS clicked_product_id,
  c.device,
  c.event_ts AS click_ts,
  o.order_id,
  o.order_ts,
  o.total AS order_total,
  o.province,
  CASE
    WHEN o.order_id IS NOT NULL
    THEN CAST(unix_timestamp(o.order_ts) - unix_timestamp(c.event_ts) AS BIGINT)
  END AS seconds_to_order,
  current_timestamp() AS audit_timestamp,
  'silver_stream_stream_left' AS source_system
FROM STREAM(clicks_checkout) WATERMARK event_ts DELAY OF INTERVAL 1 MINUTE AS c
LEFT OUTER JOIN STREAM(orders_placed) WATERMARK order_ts DELAY OF INTERVAL 10 MINUTES AS o
  ON c.customer_id = o.customer_id
 AND o.order_ts >= c.event_ts
 AND o.order_ts <= c.event_ts + INTERVAL 30 MINUTES;
