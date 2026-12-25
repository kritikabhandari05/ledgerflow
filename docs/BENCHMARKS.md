# Benchmarks

Everything between the two markers below is written by `npm run bench`, so the numbers always come from a real run on the machine named there.

<!-- bench:start -->
_Not measured yet. Run `npm run bench`._
<!-- bench:end -->

## How to run it

Start Docker Desktop, then:

```bash
npm run bench                    # 50 users, about 6 minutes plus the first image build
node loadtest/bench.mjs 100      # the same with 100 users
```

It works the same in PowerShell, macOS and Linux. The script:

1. stops your normal stack (its data is kept) and starts a separate, empty one called `ledgerflow-bench`
2. raises the rate limit and the risk limits for that stack only, because the defaults (5 transfers per user per minute) would reject almost everything
3. sends 50 deposits at the same instant
4. runs `loadtest/transfers.js` three times
5. runs reconciliation, and saves the results only if the books balance
6. deletes the benchmark stack

## Reading the results

- **Create transfer** is the time until the API answers `202 PENDING`.
- **Request to COMPLETED** is the whole saga: outbox, Kafka, risk, outbox, Kafka, ledger. Each of the two outbox trips waits for the next poll (`OUTBOX_POLL_MS`, 100 ms), so roughly 100 to 200 ms of it is polling, not work.
- **Requests per second** includes the status polling that each user does while waiting. Each user also pauses 0.2 s between transfers, so this is not the system's maximum.
- Quote the middle run, and say that k6 shared the CPU with the system under test.

## Experiments

Change one thing, run it again and compare:

- `OUTBOX_POLL_MS=20` in `.env`: how much of the settle time was waiting for the relay?
- `node loadtest/bench.mjs 200`: which number gets worse first?
