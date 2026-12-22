# Benchmarks

Fill this in from **your own** runs. Resume numbers must be reproducible.

## Setup
1. In `.env`, set `RATE_LIMIT_PER_MINUTE=1000000`.
2. `docker compose up --build -d`
3. Open Grafana at http://localhost:3001 → ledgerflow dashboard.

## Run
```bash
docker run --rm -i -e BASE_URL=http://host.docker.internal:3000 -e USERS=50 grafana/k6 run - < loadtest/transfers.js
```

| Metric (from k6 summary) | Value |
|---|---|
| Machine (CPU / RAM / OS) | |
| Virtual users | |
| `http_reqs` (req/s) | |
| `create_transfer` p95 / p99 | |
| `transfer_settle_ms` p95 (request → COMPLETED, through Kafka) | |
| `transfers_completed` | |
| Errors (`http_req_failed`) | |

After the run, call `GET /v1/admin/reconciliation` with an admin token. It must return `"ok": true`. Mention this in interviews: "after N thousand transfers under load, the books still reconciled to zero."

## Scaling experiment (good interview story)
Run the same test with `docker compose up --scale worker=1` and then `--scale worker=3`. Compare `transfer_settle_ms` and the outbox lag panel.
