import type { FastifyInstance } from "fastify";
import { pino } from "pino";
import { buildApp } from "../src/api/app.js";
import { loadConfig, type Config } from "../src/config.js";
import { connect, PgliteDb, type Db } from "../src/db/db.js";
import { migrate } from "../src/db/migrate.js";
import { InMemoryBus } from "../src/events/bus.js";
import { OutboxRelay, pendingOutbox } from "../src/ledger/outbox.js";
import { startRiskService } from "../src/risk/service.js";
import { startLedgerConsumer } from "../src/worker/ledgerConsumer.js";

export interface Harness {
  db: Db;
  bus: InMemoryBus;
  app: FastifyInstance;
  relay: OutboxRelay;
  cfg: Config;
  /** Runs the outbox relay and the bus until every event has been handled. */
  settle(): Promise<void>;
  token(userId: string, role?: "user" | "admin"): Promise<string>;
  close(): Promise<void>;
}

/**
 * Wires the whole system in-process: API + risk service + ledger worker +
 * outbox relay on an in-memory bus. Uses real Postgres if TEST_DATABASE_URL
 * is set, otherwise an in-memory PGlite (real Postgres in WebAssembly).
 */
export async function createHarness(overrides: Record<string, string> = {}): Promise<Harness> {
  const cfg = loadConfig({ NODE_ENV: "test", RATE_LIMIT_PER_MINUTE: "10000", ...overrides });
  const url = process.env.TEST_DATABASE_URL;
  const db = url ? await connect(url) : await PgliteDb.create();
  if (url) await db.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
  await migrate(db);
  const log = pino({ level: "silent" });
  const bus = new InMemoryBus(log, 1);
  const riskCfg = {
    maxSingleAmount: cfg.RISK_MAX_SINGLE_AMOUNT,
    maxTransfersPerMinute: cfg.RISK_MAX_TRANSFERS_PER_MINUTE,
    maxDailyAmount: cfg.RISK_MAX_DAILY_AMOUNT,
  };
  await startRiskService(db, bus, riskCfg, log);
  await startLedgerConsumer(db, bus, log);
  const relay = new OutboxRelay(db, bus, log);
  const app = await buildApp(db, cfg);

  const settle = async () => {
    for (let i = 0; i < 100; i++) {
      await relay.pollOnce();
      await bus.idle();
      if ((await pendingOutbox(db)) === 0) {
        await bus.idle();
        if ((await pendingOutbox(db)) === 0) return;
      }
    }
    throw new Error("system did not settle");
  };

  const token = async (userId: string, role: "user" | "admin" = "user") => {
    const r = await app.inject({ method: "POST", url: "/v1/dev/token", payload: { userId, role } });
    return r.json().token as string;
  };

  return {
    db,
    bus,
    app,
    relay,
    cfg,
    settle,
    token,
    close: async () => {
      await app.close();
      await db.close();
    },
  };
}

export const authz = (token: string, extra: Record<string, string> = {}) => ({
  authorization: `Bearer ${token}`,
  ...extra,
});
