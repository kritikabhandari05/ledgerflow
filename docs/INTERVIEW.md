# Interview prep: LedgerFlow

## 30-second pitch
"I built an event-driven payments backend in TypeScript with Postgres and Kafka. It has a double-entry ledger, so the books always sum to zero, and I wrote a reconciliation job that proves it. Transfers go through a saga: the API records a pending transfer, a risk service applies velocity and limit rules, and a ledger worker moves the money under row locks. I solved the classic reliability problems: idempotency keys so retries never double-charge, a transactional outbox so events are never lost, and an inbox table so duplicate Kafka deliveries have no effect. I tested 100 concurrent debits against one account and it never overdraws."

## Likely questions

**Why not store balance only, or entries only?**
Entries alone are the source of truth and auditable, but computing a balance means summing all of them (slow). A balance alone can't be audited. I keep both, updated in one transaction, and reconciliation checks that they agree.

**How do you prevent double spending?**
Lock both account rows with `FOR UPDATE`, in id order, and check the balance after the lock. A CHECK constraint is the final guard. Proven by the 100-parallel-debits test: exactly 10 succeed.

**Why lock in id order?**
Deadlock avoidance: every transaction acquires locks in the same global order, so no cycle can form. Same idea as lock ordering in OS courses.

**Pessimistic vs optimistic locking?**
Pessimistic (`FOR UPDATE`) suits hot accounts with high contention, because waiting beats retrying. Optimistic (version column) suits low contention, with no locks held. I use the row lock as the primary mechanism and the version check as a safety net.

**Isolation level?**
READ COMMITTED (the Postgres default) plus explicit row locks. Under SERIALIZABLE I could drop the locks, but I'd get more aborts and need retries. The adapter already retries `40001` and `40P01`.

**Explain idempotency keys. What if two identical requests arrive at the same time?**
The key is inserted with `ON CONFLICT DO NOTHING` inside the same transaction as the transfer. The second request blocks on the unique index until the first commits, then returns the stored response. Tested with 20 concurrent requests sharing one key.

**What is the dual-write problem, and how does the outbox fix it?**
Writing to the DB and to Kafka are two separate systems, and you can't commit both atomically. The outbox makes the event part of the DB transaction; a relay publishes it later. Debezium-based outboxes do the same by reading the WAL.

**Kafka gives at-least-once. How do you get exactly-once?**
An idempotent consumer: each consumer records `(consumer, event_id)` in the same transaction as its side effects. A redelivery hits the primary-key conflict and is skipped. Kafka's own exactly-once (transactions) only covers Kafka-to-Kafka, not Kafka-to-Postgres.

**Ordering?**
Kafka orders within a partition. I key by transferId, so all events of one transfer are ordered. There's no global order across transfers, and none is needed.

**What if the risk service is down?**
Transfers stay PENDING and events wait in Kafka. When it recovers it resumes from its committed offset. The API is unaffected. Consumer lag is shown in Kafka UI.

**Poison message?**
Retried with exponential backoff, then routed to `<topic>.dlq`, so the partition keeps moving. Ops can inspect and replay it.

**How does this scale?**
The API is stateless (HPA). Workers scale up to the partition count (6). The relay scales thanks to SKIP LOCKED. The DB is the limit: next steps are partitioning `ledger_entries` by time, read replicas for statements, and sharding by account id for very large scale.

**Why CDC to ClickHouse?**
Analytics shouldn't load the payment database. A column store handles aggregates over millions of rows in milliseconds. CDC needs no code in the app, and ReplacingMergeTree handles duplicates.

**What would you change for production?**
A real identity provider (OAuth2/OIDC), secrets in a vault, mTLS between services, OpenTelemetry tracing, outbox cleanup, an audit log of admin actions, PCI considerations if handling cards.

## Numbers to know (measure on YOUR machine; see docs/BENCHMARKS.md)
- Transfer creation p95: ______
- Request → COMPLETED (end-to-end saga) p95: ______
- Concurrent-debit test: 100 parallel, 10 succeed, 0 overdrafts (from the test)
