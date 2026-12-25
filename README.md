# LedgerFlow — event-driven payments & double-entry ledger

A backend for moving money safely. It's built the way fintech systems (Stripe, Razorpay, Navi, banks' core ledgers) solve the hard parts:

- **Double-entry ledger**: every transfer writes exactly one debit and one credit, so the books always sum to zero. A reconciliation endpoint proves it.
- **Idempotency keys**: retrying a request (timeout, mobile network, double click) never charges twice, even when 20 identical requests arrive at the same moment.
- **Transactional outbox → Kafka**: state changes and their events commit atomically. No "saved to DB but the event was lost" bugs.
- **Exactly-once processing on top of at-least-once delivery**: consumers de-duplicate using an inbox table.
- **Saga across services**: the API, a risk engine (velocity, limits, new-account rules) and the ledger poster communicate only through events.
- **Concurrency-safe balances**: row locks in deterministic order, an optimistic version check, and a database `CHECK` constraint as the final guard. Tested with 100 parallel debits, opposing transfers and simultaneous deposits.
- **Refunds**: full or partial, never more than the original amount, even when 20 refunds arrive at once. A refund is a new ledger posting; history is never edited.
- **Survives outages**: services stay up through a database restart, messages wait for the database instead of being dropped, and an unreadable Kafka message goes to a dead-letter topic instead of stopping the consumer.
- **Change data capture**: Debezium streams ledger rows from Postgres into Kafka and then into ClickHouse for analytics, without touching the transactional database.
- **Production concerns**: JWT auth, per-user rate limiting, Prometheus metrics and a Grafana dashboard, structured logs, Docker, Kubernetes manifests with an HPA, GitHub Actions CI, and a k6 load test.

```
            ┌──────────┐  POST /v1/transfers (Idempotency-Key)
 client ───▶│   API    │── tx: idempotency key + transfer(PENDING) + outbox row
            └──────────┘
                  │ outbox relay (FOR UPDATE SKIP LOCKED)
                  ▼
        ┌──────────────── Kafka ────────────────┐
        │ transfers.requested                   │
        │        │                              │
        │        ▼                              │
        │  ┌───────────┐  risk.decisions        │
        │  │   risk    │──────────┐             │
        │  └───────────┘          ▼             │
        │                  ┌──────────────┐     │
        │                  │ ledger poster│ tx: lock accounts → 2 entries → COMPLETED/FAILED
        │                  └──────────────┘     │
        │                         │ transfers.settled
        └─────────────────────────┼─────────────┘
                                  ▼
   Postgres ──(Debezium CDC)──▶ Kafka ──▶ ClickHouse  (analytics: daily volume, top receivers)
```

## Run it

### 1. Zero-setup dev mode (no Docker needed)

Requires **Node.js 20+**. The app uses an embedded Postgres (PGlite) and an in-memory event bus.

```bash
npm install
npm run dev            # http://localhost:3000
```

Then open `requests.http` in VS Code with the **REST Client** extension and click through the whole flow. A curl version is below.

### 2. Full stack with Docker (Postgres + Kafka + 3 services + observability)

```bash
cp .env.example .env                         # Windows: copy .env.example .env
docker compose up --build
docker compose --profile analytics up --build   # adds Debezium + ClickHouse
```

| Service | URL |
|---|---|
| API | http://localhost:3000 |
| Kafka UI (topics, messages, consumer lag) | http://localhost:8080 |
| Prometheus | http://localhost:9090 |
| Grafana → "ledgerflow" dashboard | http://localhost:3001 |
| ClickHouse (analytics profile) | http://localhost:8123/play |

Scale the workers and watch the consumer group rebalance: `docker compose up --scale worker=3`.

In ClickHouse (http://localhost:8123/play):
```sql
SELECT * FROM analytics.daily_volume;
SELECT * FROM analytics.top_receivers;
```

### curl walkthrough (bash; on Windows use Git Bash or the requests.http file)

```bash
T=$(curl -s -XPOST localhost:3000/v1/dev/token -H 'content-type: application/json' -d '{"userId":"alice"}' | jq -r .token)
A=$(curl -s -XPOST localhost:3000/v1/accounts -H "authorization: Bearer $T" -H 'content-type: application/json' -d '{"currency":"INR"}' | jq -r .id)
B=$(curl -s -XPOST localhost:3000/v1/accounts -H "authorization: Bearer $T" -H 'content-type: application/json' -d '{"currency":"INR"}' | jq -r .id)
curl -s -XPOST localhost:3000/v1/accounts/$A/deposits -H "authorization: Bearer $T" -H 'idempotency-key: dep-1' \
     -H 'content-type: application/json' -d '{"amount":"100000","currency":"INR"}'
curl -s -XPOST localhost:3000/v1/transfers -H "authorization: Bearer $T" -H 'idempotency-key: tr-1' \
     -H 'content-type: application/json' -d "{\"fromAccountId\":\"$A\",\"toAccountId\":\"$B\",\"amount\":\"2500\",\"currency\":\"INR\"}"
```

## API

All money amounts are **strings of integer minor units** ("12550" = ₹125.50). Floats are never used for money.

| Method | Path | Notes |
|---|---|---|
| POST | `/v1/dev/token` | demo token `{userId, role?}`; disable with `ENABLE_DEV_TOKENS=false` |
| POST | `/v1/accounts` | `{currency}` → 201 |
| GET | `/v1/accounts`, `/v1/accounts/:id` | only your own accounts |
| GET | `/v1/accounts/:id/statement?limit=&before=` | cursor-paginated ledger lines with running balance |
| POST | `/v1/accounts/:id/deposits` | **Idempotency-Key required**; posts immediately → 201 |
| POST | `/v1/transfers` | **Idempotency-Key required** → 202 `PENDING` |
| GET | `/v1/transfers/:id`, `/v1/transfers` | status: `PENDING → COMPLETED / REJECTED / FAILED` |
| POST | `/v1/transfers/:id/refunds` | **Idempotency-Key required**; `{amount?, reason?}`, only the receiver may refund; no amount = everything left → 201 |
| GET | `/v1/transfers/:id/refunds` | refund history and remaining amount, for sender and receiver |
| GET | `/v1/admin/reconciliation` | admin only: zero-sum check, balance vs. entries, malformed transfers, refund totals |
| GET | `/metrics`, `/healthz`, `/readyz` | Prometheus and probes |

Errors look like `{ "error": "insufficient_funds", "message": "..." }`. Status codes: 400 validation · 401 no token · 403 not your account · 404 · 409 not refundable / already refunded · 422 idempotency key reused / currency mismatch / refund too large / receiver has insufficient funds · 429 rate limited.

## Tests

```bash
npm test                                    # 49 tests on embedded Postgres
TEST_DATABASE_URL=postgres://ledger:ledger@localhost:5432/ledger npm test   # + 6 concurrency tests
```
On Windows PowerShell: `$env:TEST_DATABASE_URL="postgres://ledger:ledger@localhost:5432/ledger"; npm test`. Start Postgres with `docker compose up postgres -d` first.

| Test | What it proves |
|---|---|
| `never overdraws an account under 100 concurrent debits` | balance 1,000 and 100 parallel debits of 100: exactly 10 succeed, 90 fail, books balance |
| `does not deadlock on opposing transfers` | 50 interleaved A→B / B→A transfers all complete |
| `does not deadlock on simultaneous deposits` | 20 deposits at once all succeed, and Postgres reports zero deadlocks |
| `never refunds more than the original when refunds race` | 20 parallel refunds of 300 on a payment of 1,000: exactly 3 succeed |
| `applies the velocity limit exactly, even with parallel risk workers` | 15 parallel requests, limit 5: exactly 5 approved |
| `charges once for 20 concurrent requests with the same idempotency key` | one transfer row, one charge |
| `ignores a redelivered risk decision` | at-least-once delivery + inbox = exactly-once effect |
| `moves money through request → risk approval → ledger posting` | full saga + statement + reconciliation |
| risk, auth, validation, rate-limit, DLQ tests | see `test/` |

## Load testing

```bash
npm run bench
```
With Docker running, this starts a clean copy of the stack, sends 50 deposits at the same instant, runs the k6 test three times, checks that the books balance, and writes the results into [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Deploy

- **Container registry**: CI pushes `ghcr.io/<you>/ledgerflow:latest` on every push to `main`.
- **Kubernetes**: `deploy/k8s/ledgerflow.yaml` has a migrate Job, the API (2 replicas + HPA), workers, risk, probes and resource limits. Replace `YOUR_GITHUB_USERNAME`.
- **Free cloud options**: Render or Railway (one service per role), Neon (Postgres), Upstash or Aiven (Kafka). Run `api` and `worker` as two services with the same image and different `CMD`.

## Layout

```
src/api/app.ts              HTTP routes, auth, rate limit, error mapping
src/ledger/transfers.ts     idempotency, transfer request, refunds, posting (locks + double entry)
src/ledger/outbox.ts        outbox writer, relay, inbox de-dup
src/ledger/reconciliation.ts  books audit
src/risk/engine.ts          pure risk rules;  src/risk/service.ts  consumer
src/worker/ledgerConsumer.ts  applies risk decisions
src/events/                 bus abstraction: Kafka + in-memory
src/db/                     Postgres / PGlite adapters, migrations
loadtest/                   k6 script and the one-command benchmark runner
deploy/                     Prometheus, Grafana, Debezium, ClickHouse, Kubernetes
docs/                       DESIGN.md, INTERVIEW.md, BENCHMARKS.md
```
