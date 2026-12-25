import type { Db } from "./db.js";

/**
 * Schema. Money is stored as BIGINT minor units (paise/cents) — never floats.
 *
 * Invariants enforced by the database itself:
 *  - user accounts can never go negative (CHECK constraint)
 *  - every ledger entry is non-zero and belongs to a transfer
 *  - an idempotency key is unique per owner (PRIMARY KEY)
 *  - an event is processed at most once per consumer (PRIMARY KEY on inbox)
 */
export const MIGRATIONS: { id: number; sql: string }[] = [
  {
    id: 1,
    sql: `
CREATE TABLE IF NOT EXISTS accounts (
  id          UUID PRIMARY KEY,
  owner_id    TEXT        NOT NULL,
  currency    CHAR(3)     NOT NULL,
  kind        TEXT        NOT NULL DEFAULT 'user' CHECK (kind IN ('user', 'system')),
  balance     BIGINT      NOT NULL DEFAULT 0,
  version     BIGINT      NOT NULL DEFAULT 0,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT user_balance_non_negative CHECK (kind = 'system' OR balance >= 0)
);
CREATE INDEX IF NOT EXISTS accounts_owner_idx ON accounts (owner_id);
CREATE UNIQUE INDEX IF NOT EXISTS accounts_one_system_per_currency
  ON accounts (currency) WHERE kind = 'system';

CREATE TABLE IF NOT EXISTS transfers (
  id              UUID PRIMARY KEY,
  kind            TEXT        NOT NULL CHECK (kind IN ('transfer', 'deposit')),
  owner_id        TEXT        NOT NULL,
  from_account_id UUID        NOT NULL REFERENCES accounts (id),
  to_account_id   UUID        NOT NULL REFERENCES accounts (id),
  amount          BIGINT      NOT NULL CHECK (amount > 0),
  currency        CHAR(3)     NOT NULL,
  status          TEXT        NOT NULL CHECK (status IN ('PENDING', 'COMPLETED', 'REJECTED', 'FAILED')),
  failure_reason  TEXT,
  reference       TEXT,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  CONSTRAINT different_accounts CHECK (from_account_id <> to_account_id)
);
CREATE INDEX IF NOT EXISTS transfers_owner_idx ON transfers (owner_id, created_at DESC);

CREATE TABLE IF NOT EXISTS ledger_entries (
  id            BIGSERIAL PRIMARY KEY,
  transfer_id   UUID        NOT NULL REFERENCES transfers (id),
  account_id    UUID        NOT NULL REFERENCES accounts (id),
  amount        BIGINT      NOT NULL CHECK (amount <> 0), -- debit < 0 < credit
  currency      CHAR(3)     NOT NULL,
  balance_after BIGINT      NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ledger_entries_account_idx ON ledger_entries (account_id, id DESC);
CREATE INDEX IF NOT EXISTS ledger_entries_transfer_idx ON ledger_entries (transfer_id);

CREATE TABLE IF NOT EXISTS idempotency_keys (
  owner_id     TEXT        NOT NULL,
  key          TEXT        NOT NULL,
  request_hash TEXT        NOT NULL,
  status_code  INT,
  response     JSONB,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (owner_id, key)
);

-- Transactional outbox: events are written in the SAME transaction as the
-- state change, then published to Kafka by the relay (at-least-once).
CREATE TABLE IF NOT EXISTS outbox (
  id           UUID PRIMARY KEY,
  topic        TEXT        NOT NULL,
  msg_key      TEXT        NOT NULL,
  payload      JSONB       NOT NULL,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_unpublished_idx ON outbox (created_at) WHERE published_at IS NULL;

-- Inbox / dedupe table: makes at-least-once delivery effectively exactly-once.
CREATE TABLE IF NOT EXISTS processed_events (
  consumer     TEXT        NOT NULL,
  event_id     UUID        NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);

-- Risk service state (in a real deployment this lives in the risk service's own database).
CREATE TABLE IF NOT EXISTS risk_activity (
  transfer_id UUID PRIMARY KEY,
  owner_id    TEXT        NOT NULL,
  amount      BIGINT      NOT NULL,
  currency    CHAR(3)     NOT NULL,
  decision    TEXT        NOT NULL,
  reasons     JSONB       NOT NULL,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS risk_activity_owner_idx ON risk_activity (owner_id, created_at DESC);
`,
  },
  {
    // Refunds, and risk history dated by when the transfer was requested.
    id: 2,
    sql: `
ALTER TABLE transfers DROP CONSTRAINT IF EXISTS transfers_kind_check;
ALTER TABLE transfers ADD CONSTRAINT transfers_kind_check CHECK (kind IN ('transfer', 'deposit', 'refund'));

-- A refund is its own transfer row that points at the transfer it reverses.
ALTER TABLE transfers ADD COLUMN IF NOT EXISTS refund_of UUID REFERENCES transfers (id);
ALTER TABLE transfers ADD CONSTRAINT refund_points_to_original CHECK ((kind = 'refund') = (refund_of IS NOT NULL));
CREATE INDEX IF NOT EXISTS transfers_refund_of_idx ON transfers (refund_of) WHERE refund_of IS NOT NULL;

-- Running total refunded so far. The CHECK makes over-refunding impossible even if the code has a bug.
ALTER TABLE transfers ADD COLUMN IF NOT EXISTS refunded_amount BIGINT NOT NULL DEFAULT 0;
ALTER TABLE transfers ADD CONSTRAINT refund_within_original CHECK (refunded_amount BETWEEN 0 AND amount);

ALTER TABLE risk_activity ADD COLUMN IF NOT EXISTS requested_at TIMESTAMPTZ NOT NULL DEFAULT now();
UPDATE risk_activity SET requested_at = created_at;
DROP INDEX IF EXISTS risk_activity_owner_idx;
CREATE INDEX IF NOT EXISTS risk_activity_owner_requested_idx ON risk_activity (owner_id, requested_at DESC);
`,
  },
];

export async function migrate(db: Db): Promise<void> {
  await db.exec(`CREATE TABLE IF NOT EXISTS schema_migrations (
    id INT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`);
  const { rows } = await db.query<{ id: number }>("SELECT id FROM schema_migrations");
  const done = new Set(rows.map((r) => Number(r.id)));
  for (const m of MIGRATIONS) {
    if (done.has(m.id)) continue;
    await db.exec(m.sql);
    await db.query("INSERT INTO schema_migrations (id) VALUES ($1)", [m.id]);
  }
}
