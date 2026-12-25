import { createHash, randomUUID } from "node:crypto";
import type { Db, Queryable } from "../db/db.js";
import { badRequest, conflict, forbidden, notFound, unprocessable } from "../errors.js";
import { TOPICS, type TransferRequested, type TransferSettled } from "../events/types.js";
import { metrics } from "../metrics.js";
import { toBig } from "../money.js";
import { getOwnedAccount, getAccount, systemAccount, toAccount } from "./accounts.js";
import { enqueue } from "./outbox.js";

export type TransferKind = "transfer" | "deposit" | "refund";
export type TransferStatus = "PENDING" | "COMPLETED" | "REJECTED" | "FAILED";

export interface Transfer {
  id: string;
  kind: TransferKind;
  ownerId: string;
  fromAccountId: string;
  toAccountId: string;
  amount: bigint;
  currency: string;
  status: TransferStatus;
  failureReason: string | null;
  reference: string | null;
  /** For a refund: the transfer it reverses. */
  refundOf: string | null;
  /** How much of this transfer has been refunded so far. */
  refundedAmount: bigint;
  createdAt: string;
  updatedAt: string;
}

interface TransferRow {
  id: string;
  kind: TransferKind;
  owner_id: string;
  from_account_id: string;
  to_account_id: string;
  amount: unknown;
  currency: string;
  status: TransferStatus;
  failure_reason: string | null;
  reference: string | null;
  refund_of: string | null;
  refunded_amount: unknown;
  created_at: unknown;
  updated_at: unknown;
}

const toTransfer = (r: TransferRow): Transfer => ({
  id: r.id,
  kind: r.kind,
  ownerId: r.owner_id,
  fromAccountId: r.from_account_id,
  toAccountId: r.to_account_id,
  amount: toBig(r.amount),
  currency: r.currency.trim(),
  status: r.status,
  failureReason: r.failure_reason,
  reference: r.reference,
  refundOf: r.refund_of,
  refundedAmount: toBig(r.refunded_amount),
  createdAt: new Date(r.created_at as string).toISOString(),
  updatedAt: new Date(r.updated_at as string).toISOString(),
});

export const transferJson = (t: Transfer) => ({
  id: t.id,
  kind: t.kind,
  fromAccountId: t.fromAccountId,
  toAccountId: t.toAccountId,
  amount: t.amount.toString(),
  currency: t.currency,
  status: t.status,
  failureReason: t.failureReason,
  reference: t.reference,
  refundOf: t.refundOf,
  refundedAmount: t.refundedAmount.toString(),
  createdAt: t.createdAt,
  updatedAt: t.updatedAt,
});

export async function getTransfer(q: Queryable, id: string): Promise<Transfer | null> {
  const { rows } = await q.query<TransferRow>("SELECT * FROM transfers WHERE id = $1", [id]);
  return rows[0] ? toTransfer(rows[0]) : null;
}

// --------------------------------------------------------------------------
// Idempotency
// --------------------------------------------------------------------------

export interface HttpResult {
  status: number;
  body: unknown;
  replayed?: boolean;
}

export function requestHash(route: string, body: unknown): string {
  return createHash("sha256").update(route).update(JSON.stringify(body ?? null)).digest("hex");
}

/**
 * Runs `fn` at most once per (owner, key). The key row is inserted in the
 * same transaction as the business change:
 *  - first request: inserts the key, runs fn, stores the response, commits.
 *  - retry (same body): the INSERT conflicts, the stored response is returned.
 *  - concurrent duplicate: the second INSERT blocks on the unique index until
 *    the first commits, then sees the stored response. No double transfer.
 *  - same key, different body: 422 (a client bug, never silently ignored).
 * If fn throws, the transaction rolls back and the key is released.
 */
export async function withIdempotency(
  db: Db,
  ownerId: string,
  key: string | undefined,
  hash: string,
  fn: (q: Queryable) => Promise<HttpResult>,
): Promise<HttpResult> {
  if (!key || key.length > 255) throw badRequest("Idempotency-Key header is required (max 255 chars)");
  return db.tx(async (q) => {
    const ins = await q.query(
      `INSERT INTO idempotency_keys (owner_id, key, request_hash) VALUES ($1, $2, $3)
       ON CONFLICT DO NOTHING RETURNING key`,
      [ownerId, key, hash],
    );
    if (ins.rows.length === 0) {
      const { rows } = await q.query<{ request_hash: string; status_code: number; response: unknown }>(
        "SELECT request_hash, status_code, response FROM idempotency_keys WHERE owner_id = $1 AND key = $2",
        [ownerId, key],
      );
      const prev = rows[0]!;
      if (prev.request_hash !== hash) {
        throw unprocessable("idempotency_key_reused", "Idempotency-Key was already used with a different request");
      }
      const body = typeof prev.response === "string" ? JSON.parse(prev.response) : prev.response;
      return { status: prev.status_code, body, replayed: true };
    }
    const result = await fn(q);
    await q.query(
      "UPDATE idempotency_keys SET status_code = $3, response = $4::jsonb WHERE owner_id = $1 AND key = $2",
      [ownerId, key, result.status, JSON.stringify(result.body)],
    );
    return result;
  });
}

// --------------------------------------------------------------------------
// Commands
// --------------------------------------------------------------------------

export interface TransferRequest {
  fromAccountId: string;
  toAccountId: string;
  amount: bigint;
  currency: string;
  reference?: string;
}

/**
 * Step 1 of the transfer saga: validate, record a PENDING transfer and emit
 * `transfers.requested` (via the outbox) for the risk service. Money does
 * not move yet. Returns 202 Accepted; clients poll GET /v1/transfers/:id.
 */
export async function requestTransfer(q: Queryable, ownerId: string, req: TransferRequest): Promise<HttpResult> {
  if (req.fromAccountId === req.toAccountId) throw badRequest("cannot transfer to the same account");
  const from = await getOwnedAccount(q, req.fromAccountId, ownerId);
  const to = await getAccount(q, req.toAccountId);
  if (!to || to.kind !== "user") throw notFound("destination account");
  if (from.currency !== req.currency || to.currency !== req.currency) {
    throw unprocessable("currency_mismatch", "both accounts must be in the transfer currency");
  }
  const id = randomUUID();
  const { rows } = await q.query<TransferRow>(
    `INSERT INTO transfers (id, kind, owner_id, from_account_id, to_account_id, amount, currency, status, reference)
     VALUES ($1, 'transfer', $2, $3, $4, $5, $6, 'PENDING', $7) RETURNING *`,
    [id, ownerId, from.id, to.id, req.amount.toString(), req.currency, req.reference ?? null],
  );
  const data: TransferRequested = {
    transferId: id,
    ownerId,
    fromAccountId: from.id,
    toAccountId: to.id,
    amount: req.amount.toString(),
    currency: req.currency,
  };
  // Keyed by owner, so Kafka keeps one user's requests in order for the velocity rule.
  await enqueue(q, TOPICS.transferRequested, ownerId, "transfer.requested", data);
  return { status: 202, body: transferJson(toTransfer(rows[0]!)) };
}

/**
 * A deposit moves money from the currency's system account (the outside
 * world) into a user account. It is posted synchronously — in a real
 * system this would be triggered by a payment-gateway webhook.
 */
export async function deposit(
  q: Queryable,
  ownerId: string,
  accountId: string,
  amount: bigint,
  currency: string,
): Promise<HttpResult> {
  const acc = await getOwnedAccount(q, accountId, ownerId);
  if (acc.currency !== currency) throw unprocessable("currency_mismatch", "account currency differs");
  const sys = await systemAccount(q, currency);
  const id = randomUUID();
  await q.query(
    `INSERT INTO transfers (id, kind, owner_id, from_account_id, to_account_id, amount, currency, status, reference)
     VALUES ($1, 'deposit', $2, $3, $4, $5, $6, 'PENDING', 'deposit')`,
    [id, ownerId, sys, acc.id, amount.toString(), currency],
  );
  await postTransfer(q, id);
  const t = (await getTransfer(q, id))!;
  return { status: 201, body: transferJson(t) };
}

/**
 * Refunds all or part of a completed transfer. The receiver gives the money
 * back, so only the owner of the receiving account may call this.
 *
 * A refund is a new transfer in the opposite direction; the original entries
 * are never edited. It is posted synchronously and skips the risk engine: it
 * can only return money to where it came from, up to the original amount.
 *
 * The original row is locked before checking how much is left. Two refunds
 * arriving together therefore run one after the other, and the second one
 * sees the first one's total. A CHECK constraint backs this up.
 */
export async function refundTransfer(
  q: Queryable,
  callerId: string,
  transferId: string,
  requested: bigint | undefined, // undefined = everything that is left
  reason?: string,
): Promise<HttpResult> {
  const original = await getTransferAsParty(q, transferId, callerId, { lock: true });
  const receiver = (await getAccount(q, original.toAccountId))!;
  if (receiver.ownerId !== callerId) throw forbidden("only the receiver of a transfer can refund it");
  if (original.kind !== "transfer") throw conflict("not_refundable", `a ${original.kind} can't be refunded`);
  if (original.status !== "COMPLETED") throw conflict("not_refundable", `transfer is ${original.status}, not COMPLETED`);

  const remaining = original.amount - original.refundedAmount;
  if (remaining === 0n) throw conflict("already_refunded", "transfer is already fully refunded");
  const amount = requested ?? remaining;
  if (amount > remaining) {
    throw unprocessable("refund_exceeds_remaining", `only ${remaining} of ${original.amount} can still be refunded`);
  }

  const id = randomUUID();
  await q.query(
    `INSERT INTO transfers (id, kind, owner_id, from_account_id, to_account_id, amount, currency, status, reference, refund_of)
     VALUES ($1, 'refund', $2, $3, $4, $5, $6, 'PENDING', $7, $8)`,
    [id, callerId, original.toAccountId, original.fromAccountId, amount.toString(), original.currency, reason ?? null, original.id],
  );
  if ((await postTransfer(q, id)) !== "COMPLETED") {
    // Rolls everything back, including the idempotency key, so the same request can be retried after a top-up.
    throw unprocessable("insufficient_funds", "the receiving account no longer holds enough to refund this");
  }
  await q.query("UPDATE transfers SET refunded_amount = refunded_amount + $2, updated_at = now() WHERE id = $1", [
    original.id,
    amount.toString(),
  ]);
  return { status: 201, body: transferJson((await getTransfer(q, id))!) };
}

/** Loads a transfer if `userId` sent or received it. Anyone else gets a 404, so ids don't leak. */
async function getTransferAsParty(q: Queryable, id: string, userId: string, opts = { lock: false }): Promise<Transfer> {
  const { rows } = await q.query<TransferRow>(
    `SELECT t.* FROM transfers t
      WHERE t.id = $1
        AND EXISTS (SELECT 1 FROM accounts a WHERE a.id IN (t.from_account_id, t.to_account_id) AND a.owner_id = $2)
      ${opts.lock ? "FOR UPDATE OF t" : ""}`,
    [id, userId],
  );
  if (!rows[0]) throw notFound("transfer");
  return toTransfer(rows[0]);
}

/** Refund history of a transfer, visible to both its sender and its receiver. */
export async function listRefunds(q: Queryable, userId: string, transferId: string) {
  const original = await getTransferAsParty(q, transferId, userId);
  const { rows } = await q.query<TransferRow>("SELECT * FROM transfers WHERE refund_of = $1 ORDER BY created_at, id", [
    original.id,
  ]);
  const refundable = original.kind === "transfer" && original.status === "COMPLETED";
  return {
    transferId: original.id,
    amount: original.amount.toString(),
    refundedAmount: original.refundedAmount.toString(),
    remainingAmount: (refundable ? original.amount - original.refundedAmount : 0n).toString(),
    items: rows.map((r) => transferJson(toTransfer(r))),
  };
}

/**
 * Posts a PENDING transfer to the ledger. Must run inside a transaction.
 *
 * Correctness under concurrency:
 *  1. The transfer row is locked first (FOR UPDATE) so two workers can't
 *     post it twice; a non-PENDING transfer is returned unchanged.
 *  2. Both account rows are locked in a deterministic order (by id), which
 *     prevents deadlocks between A→B and B→A transfers. The lock is
 *     FOR NO KEY UPDATE, not FOR UPDATE: inserting a transfer row already
 *     takes FOR KEY SHARE on both accounts (foreign key check). Two deposits
 *     would each hold that lock on the shared system account and then wait
 *     for each other to upgrade. NO KEY UPDATE doesn't conflict with
 *     KEY SHARE, but still blocks every other writer.
 *  3. The balance check and the balance update happen under those locks,
 *     so concurrent debits can't overdraw the account. The CHECK constraint
 *     on accounts is a final database-level safety net.
 *  4. Exactly two ledger entries are written: -amount and +amount. The sum
 *     of all entries is therefore always zero (verified by reconciliation).
 */
export async function postTransfer(q: Queryable, transferId: string): Promise<TransferStatus> {
  const started = process.hrtime.bigint();
  const { rows: tRows } = await q.query<TransferRow>("SELECT * FROM transfers WHERE id = $1 FOR UPDATE", [transferId]);
  if (!tRows[0]) throw notFound("transfer");
  const t = toTransfer(tRows[0]);
  if (t.status !== "PENDING") return t.status;

  const { rows: aRows } = await q.query(
    "SELECT * FROM accounts WHERE id = ANY($1::uuid[]) ORDER BY id FOR NO KEY UPDATE",
    [[t.fromAccountId, t.toAccountId]],
  );
  const accounts = aRows.map((r) => toAccount(r as unknown as Parameters<typeof toAccount>[0]));
  const from = accounts.find((a) => a.id === t.fromAccountId)!;
  const to = accounts.find((a) => a.id === t.toAccountId)!;

  if (from.kind === "user" && from.balance < t.amount) {
    await settle(q, t.id, "FAILED", "insufficient_funds");
    return "FAILED";
  }

  const fromAfter = from.balance - t.amount;
  const toAfter = to.balance + t.amount;
  for (const [acc, after] of [
    [from, fromAfter],
    [to, toAfter],
  ] as const) {
    // version check = optimistic concurrency guard on top of the row lock
    const upd = await q.query(
      "UPDATE accounts SET balance = $2, version = version + 1 WHERE id = $1 AND version = $3 RETURNING id",
      [acc.id, after.toString(), acc.version.toString()],
    );
    if (upd.rows.length !== 1) throw new Error(`concurrent modification of account ${acc.id}`);
  }
  await q.query(
    `INSERT INTO ledger_entries (transfer_id, account_id, amount, currency, balance_after)
     VALUES ($1, $2, $3, $4, $5), ($1, $6, $7, $4, $8)`,
    [
      t.id,
      from.id,
      (-t.amount).toString(),
      t.currency,
      fromAfter.toString(),
      to.id,
      t.amount.toString(),
      toAfter.toString(),
    ],
  );
  await settle(q, t.id, "COMPLETED", null);
  metrics.postDuration.observe(Number(process.hrtime.bigint() - started) / 1e9);
  return "COMPLETED";
}

/** Marks a PENDING transfer final and emits `transfers.settled`. */
export async function settle(q: Queryable, transferId: string, status: Exclude<TransferStatus, "PENDING">, reason: string | null) {
  const { rows } = await q.query(
    `UPDATE transfers SET status = $2, failure_reason = $3, updated_at = now()
      WHERE id = $1 AND status = 'PENDING' RETURNING id`,
    [transferId, status, reason],
  );
  if (rows.length === 0) return; // already final: idempotent no-op
  const data: TransferSettled = { transferId, status, reason };
  await enqueue(q, TOPICS.transferSettled, transferId, `transfer.${status.toLowerCase()}`, data);
  metrics.transfers.inc({ status });
}

export async function listTransfers(q: Queryable, ownerId: string, limit: number) {
  const { rows } = await q.query<TransferRow>(
    "SELECT * FROM transfers WHERE owner_id = $1 ORDER BY created_at DESC LIMIT $2",
    [ownerId, limit],
  );
  return rows.map(toTransfer);
}
