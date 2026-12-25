# Design notes

## 1. Money representation
- `BIGINT` minor units in Postgres, `bigint` in TypeScript, **strings** in JSON. JSON numbers are IEEE doubles: they lose precision above 2^53 and can't represent 0.1 exactly.
- Each amount carries its currency. Cross-currency transfers are rejected (FX would need its own ledger legs).

## 2. Double-entry ledger
Every posting writes two `ledger_entries`: `-amount` on the source and `+amount` on the destination. Consequences:
- `SUM(amount)` over all entries is **always 0** per currency.
- An account balance equals the sum of its entries. `accounts.balance` is a **materialized** copy, updated in the same transaction so reads are O(1).
- Deposits come from a per-currency **system account** that represents the outside world. It is allowed to go negative.
- `GET /v1/admin/reconciliation` recomputes all of this independently. That is how you would detect a bug that created or destroyed money.

## 3. Posting a transfer under concurrency (`postTransfer`)
1. `SELECT … FROM transfers WHERE id = $1 FOR UPDATE`: if it's no longer `PENDING`, return. This makes posting idempotent even without the inbox.
2. `SELECT … FROM accounts WHERE id = ANY($1) ORDER BY id FOR NO KEY UPDATE`: lock **both** accounts in a **global order**. Two opposing transfers (A→B and B→A) therefore never wait on each other in a cycle.
3. Check the balance **after** taking the lock. Checking before the lock is the classic TOCTOU race that allows overdrafts.
4. `UPDATE … WHERE id = $1 AND version = $3`: an optimistic version check as defense in depth.
5. `CHECK (kind = 'system' OR balance >= 0)`: even a future bug can't make a user balance negative.
6. Insert the 2 entries, mark the transfer `COMPLETED`, and write a `transfers.settled` outbox row, all in the same transaction.

**Why `FOR NO KEY UPDATE` and not `FOR UPDATE`?** Ordering alone wasn't enough for deposits. A deposit inserts its transfer row and posts it in one transaction, and the insert's foreign key check already takes a shared `FOR KEY SHARE` lock on the system account. Two simultaneous deposits both held that shared lock, then each asked for `FOR UPDATE` on the same row and waited for the other: a lock-upgrade deadlock. `FOR NO KEY UPDATE` doesn't conflict with `FOR KEY SHARE` (we never change the account's id), but it still blocks every other writer. To see the bug, change it back to `FOR UPDATE` in `postTransfer` and run the test `does not deadlock on simultaneous deposits`.

Deposits in one currency still queue for that one system account. If it became a bottleneck, it could be split into several and summed.

The Postgres adapter retries transactions on `40001` (serialization failure) and `40P01` (deadlock).

## 4. Idempotency
Table `idempotency_keys (owner_id, key) PRIMARY KEY`, plus a request hash and the stored response.
- `INSERT … ON CONFLICT DO NOTHING` runs in the **same transaction** as the business write.
- A concurrent duplicate blocks on the unique index until the first commits, then reads the stored response.
- Same key with a different body returns 422. Keys are scoped per user.
- If the handler throws (for example a validation error), the transaction rolls back and the key is released, so the client can fix the request and retry.

## 5. Events: outbox, relay and inbox
**Dual-write problem**: `db.commit(); kafka.send()` can crash between the two, and the event is lost. Sending first and committing second has the opposite problem: you emit an event for data that doesn't exist.

**Transactional outbox**: write the event to an `outbox` table in the business transaction. A relay polls `WHERE published_at IS NULL ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED`, publishes, and marks the rows published. `SKIP LOCKED` lets several relays share the work.

The relay is **at-least-once**: a crash between publish and update republishes the batch. So consumers use an **inbox** table (`processed_events (consumer, event_id) PK`). Inserting the event id is the first statement of the consumer's transaction. If it conflicts, the event is a duplicate and is skipped. Effect: exactly-once processing.

Kafka details: the producer is idempotent with `acks=all`; requests are keyed by owner, so one user's requests reach the risk engine in order, and later events by `transferId`; offsets are committed after the handler succeeds; after 5 failed attempts a message goes to `<topic>.dlq` so a poison message can't block a partition.

Three kinds of failure are handled differently:
- **Unreadable message** (not valid JSON): goes to the dead-letter topic at once, unchanged. Retrying can't help.
- **Database unreachable**: the message isn't at fault, so it is retried every second until the database is back, while the consumer keeps sending heartbeats to stay in its group.
- **Consumer stopped for good**: `/healthz` returns 503, so the Kubernetes liveness probe restarts it.

## 6. The transfer saga
```
API: PENDING ──transfers.requested──▶ risk ──risk.decisions──▶ ledger poster
                                                                │ APPROVED → post → COMPLETED or FAILED(insufficient_funds)
                                                                │ REJECTED → REJECTED(reasons)
                                                                ▼
                                                         transfers.settled
```
Why async? The API stays fast and available even if the risk engine is slow or down. Requests queue up in Kafka. Each service can be scaled and deployed independently. The trade-off is eventual consistency: clients poll (or would subscribe via a webhook) for the final status.

There is no compensation step because money moves in one atomic local transaction at the end of the saga. Nothing has to be undone if risk rejects.

### Refunds
`POST /v1/transfers/:id/refunds` creates a **new transfer** of kind `refund` in the opposite direction, linked by `refund_of`. The original's ledger entries are never edited, because a ledger is append-only.

- **Who:** only the receiver, since it is their money going back. The sender gets 403, and anyone else 404.
- **Not too much, even in a race:** the original row is locked (`FOR UPDATE`) before checking `amount - refunded_amount`. Simultaneous refunds run one after the other, and each sees the previous total. `CHECK (refunded_amount BETWEEN 0 AND amount)` backs this up in the database.
- **Not twice on a retry:** the same idempotency keys as every other write.
- **Receiver already spent the money:** 422 `insufficient_funds`, and everything rolls back, including the key, so the same request can be retried after a top-up.
- **Risk engine:** skipped on purpose. A refund can only return money to where it came from, up to the original amount. That also lets it post immediately, like a deposit.
- **Lock order:** original transfer, then refund row, then accounts by id. Nothing locks accounts first and a transfer second, so there is no cycle.
- **Audit:** reconciliation checks that `refunded_amount` equals the sum of the refunds and that they went to the right accounts.

## 7. Risk engine
Pure function `evaluate(input, config)`. Rules: single-transfer limit, velocity (count per minute), daily approved amount, and a tighter limit for accounts younger than 60 s. History is stored in `risk_activity`. Two details matter:
- **One user at a time.** Counting and then saving is a check-then-act race: two risk workers could both read 4 and both approve. A per-user Postgres advisory lock, held until commit, prevents it.
- **Time of the request, not of processing.** The windows use the event's `occurredAt`. Otherwise, after the risk service had been down for ten minutes, its whole backlog would look like one burst and be rejected.

The rules are deterministic and unit-tested; in production this is where an ML fraud score would plug in.

## 8. CDC analytics
Running analytics on the OLTP primary hurts payment latency. Debezium reads the Postgres WAL (logical replication, `pgoutput`) and publishes row changes to `cdc.public.ledger_entries`. ClickHouse consumes that topic (Kafka engine table → materialized view → `ReplacingMergeTree`, which de-duplicates on the key, so at-least-once is fine). Analysts query ClickHouse; the ledger database is unaffected.

## 9. What I'd add next
- A sweeper for transfers that stay `PENDING` because their message ended up in a dead-letter topic.
- Clean-up of old `idempotency_keys` and `processed_events` rows.
- Outbox cleanup job (delete published rows older than N days) and table partitioning for `ledger_entries`.
- Webhooks for transfer status instead of polling.
- Redis store for the rate limiter, so limits are shared across API replicas.
- Multi-currency FX transfers (four-legged postings through an FX account).
- OpenTelemetry tracing across API → Kafka → consumers, with the trace id in the event envelope.
