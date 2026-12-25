import { createServer } from "node:http";
import { pino } from "pino";
import { buildApp } from "./api/app.js";
import { loadConfig } from "./config.js";
import { connect } from "./db/db.js";
import { migrate } from "./db/migrate.js";
import { InMemoryBus, type EventBus } from "./events/bus.js";
import { KafkaBus } from "./events/kafka.js";
import { OutboxRelay, pendingOutbox } from "./ledger/outbox.js";
import { metrics, registry } from "./metrics.js";
import { startRiskService } from "./risk/service.js";
import { startLedgerConsumer } from "./worker/ledgerConsumer.js";

/**
 * One binary, several roles (like many real services):
 *   api     HTTP API
 *   worker  outbox relay + ledger poster (consumes risk decisions)
 *   risk    risk engine (consumes transfer requests)
 *   all     everything in one process (local dev; works with no Kafka/Postgres)
 *   migrate apply database migrations and exit
 */
const role = process.argv[2] ?? "all";
const cfg = loadConfig();
const log = pino({ level: cfg.LOG_LEVEL });

async function main() {
  const db = await connect(cfg.DATABASE_URL, cfg.PGLITE_DIR, (err) =>
    log.warn({ err: err.message }, "database connection lost; reconnecting"),
  );
  log.info({ db: db.kind, role }, "starting");
  if (role === "migrate" || role === "all" || db.kind === "pglite") await migrate(db);
  if (role === "migrate") {
    await db.close();
    return;
  }

  let bus: EventBus;
  if (cfg.KAFKA_BROKERS) {
    bus = new KafkaBus(cfg.KAFKA_BROKERS.split(","), `${cfg.KAFKA_CLIENT_ID}-${role}`, log);
  } else {
    if (role !== "all") log.warn("KAFKA_BROKERS not set: using in-memory bus (only useful with role=all)");
    bus = new InMemoryBus(log);
  }

  const closers: (() => Promise<unknown> | void)[] = [];
  const riskCfg = {
    maxSingleAmount: cfg.RISK_MAX_SINGLE_AMOUNT,
    maxTransfersPerMinute: cfg.RISK_MAX_TRANSFERS_PER_MINUTE,
    maxDailyAmount: cfg.RISK_MAX_DAILY_AMOUNT,
  };

  if (role === "risk" || role === "all") await startRiskService(db, bus, riskCfg, log);
  if (role === "worker" || role === "all") {
    await startLedgerConsumer(db, bus, log);
    const relay = new OutboxRelay(db, bus, log);
    relay.start(cfg.OUTBOX_POLL_MS);
    closers.push(() => relay.stop());
  }
  if (role === "api" || role === "all") {
    const app = await buildApp(db, cfg);
    await app.listen({ port: cfg.PORT, host: "0.0.0.0" });
    closers.push(() => app.close());
  } else {
    // Background roles have no API, but still expose /metrics and /healthz.
    const port = Number(process.env.METRICS_PORT ?? 9464);
    const srv = createServer(async (req, res) => {
      if (req.url === "/metrics") {
        if (role === "worker") {
          const pending = await pendingOutbox(db).catch(() => null); // keep serving metrics if the database is down
          if (pending !== null) metrics.outboxPending.set(pending);
        }
        res.setHeader("Content-Type", registry.contentType);
        res.end(await registry.metrics());
      } else {
        const ok = bus.healthy();
        res.statusCode = ok ? 200 : 503; // a dead consumer fails the liveness probe and gets restarted
        res.end(JSON.stringify({ ok, role }));
      }
    }).listen(port);
    closers.push(() => new Promise((r) => srv.close(() => r(undefined))));
  }

  const shutdown = async (sig: string) => {
    log.info({ sig }, "shutting down");
    for (const c of closers.reverse()) await c();
    await bus.close();
    await db.close();
    process.exit(0);
  };
  process.on("SIGINT", () => void shutdown("SIGINT"));
  process.on("SIGTERM", () => void shutdown("SIGTERM"));
}

main().catch((err) => {
  log.error({ err }, "fatal");
  process.exit(1);
});
