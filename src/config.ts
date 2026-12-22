import { z } from "zod";

const bool = z
  .string()
  .optional()
  .transform((v) => v === "true" || v === "1");

const schema = z.object({
  NODE_ENV: z.string().default("development"),
  PORT: z.coerce.number().int().default(3000),
  /** Postgres URL. If empty, an embedded PGlite database is used (dev mode, zero infra). */
  DATABASE_URL: z.string().optional().default(""),
  PGLITE_DIR: z.string().default(".data/pglite"),
  /** Comma-separated Kafka brokers. If empty, an in-memory event bus is used. */
  KAFKA_BROKERS: z.string().optional().default(""),
  KAFKA_CLIENT_ID: z.string().default("ledgerflow"),
  JWT_SECRET: z.string().min(16).default("dev-only-secret-change-me-please"),
  ENABLE_DEV_TOKENS: bool.default("true"),
  RATE_LIMIT_PER_MINUTE: z.coerce.number().int().default(300),
  OUTBOX_POLL_MS: z.coerce.number().int().default(100),
  RISK_MAX_SINGLE_AMOUNT: z.coerce.bigint().default(10_000_00n), // 10,000.00 in minor units
  RISK_MAX_TRANSFERS_PER_MINUTE: z.coerce.number().int().default(5),
  RISK_MAX_DAILY_AMOUNT: z.coerce.bigint().default(50_000_00n),
  LOG_LEVEL: z.string().default("info"),
});

export type Config = z.infer<typeof schema>;

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  const cfg = schema.parse(env);
  if (cfg.NODE_ENV === "production" && cfg.JWT_SECRET.startsWith("dev-only")) {
    throw new Error("JWT_SECRET must be set in production");
  }
  return cfg;
}
