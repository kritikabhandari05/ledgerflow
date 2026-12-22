-- Change-data-capture sink: Postgres ledger_entries -> Debezium -> Kafka -> ClickHouse.
-- The OLTP database never runs analytics queries; ClickHouse does (columnar, fast aggregates).

CREATE DATABASE IF NOT EXISTS analytics;

-- 1. Kafka engine table: a consumer reading the Debezium topic.
CREATE TABLE IF NOT EXISTS analytics.ledger_entries_queue
(
    id            Int64,
    transfer_id   String,
    account_id    String,
    amount        Int64,
    currency      String,
    balance_after Int64,
    created_at    String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'cdc.public.ledger_entries',
         kafka_group_name = 'clickhouse-ledger',
         kafka_format = 'JSONEachRow',
         kafka_skip_broken_messages = 100;

-- 2. Storage table. ReplacingMergeTree de-duplicates on the sort key, which
--    makes at-least-once CDC delivery safe.
CREATE TABLE IF NOT EXISTS analytics.ledger_entries
(
    id            Int64,
    transfer_id   String,
    account_id    String,
    amount        Int64,
    currency      LowCardinality(String),
    balance_after Int64,
    created_at    DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree
ORDER BY (currency, id);

-- 3. Materialized view = the continuous pipeline from (1) to (2).
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.ledger_entries_mv TO analytics.ledger_entries AS
SELECT id, transfer_id, account_id, amount, trim(currency) AS currency, balance_after,
       parseDateTime64BestEffort(created_at, 3, 'UTC') AS created_at
FROM analytics.ledger_entries_queue;

-- Example analytics views.
CREATE VIEW IF NOT EXISTS analytics.daily_volume AS
SELECT toDate(created_at) AS day, currency,
       countIf(amount > 0) AS postings,
       sumIf(amount, amount > 0) AS volume_minor
FROM analytics.ledger_entries FINAL
GROUP BY day, currency
ORDER BY day, currency;

CREATE VIEW IF NOT EXISTS analytics.top_receivers AS
SELECT account_id, currency, sum(amount) AS net_minor, count() AS entries
FROM analytics.ledger_entries FINAL
GROUP BY account_id, currency
ORDER BY net_minor DESC
LIMIT 20;
