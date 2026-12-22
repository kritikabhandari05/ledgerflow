import { randomUUID } from "node:crypto";
import type { Queryable } from "../db/db.js";
import { forbidden, notFound } from "../errors.js";
import { toBig } from "../money.js";

export interface Account {
  id: string;
  ownerId: string;
  currency: string;
  kind: "user" | "system";
  balance: bigint;
  version: bigint;
  createdAt: string;
}

interface AccountRow {
  id: string;
  owner_id: string;
  currency: string;
  kind: "user" | "system";
  balance: unknown;
  version: unknown;
  created_at: unknown;
}

export const toAccount = (r: AccountRow): Account => ({
  id: r.id,
  ownerId: r.owner_id,
  currency: r.currency.trim(),
  kind: r.kind,
  balance: toBig(r.balance),
  version: toBig(r.version),
  createdAt: new Date(r.created_at as string).toISOString(),
});

export const accountJson = (a: Account) => ({
  id: a.id,
  ownerId: a.ownerId,
  currency: a.currency,
  balance: a.balance.toString(),
  version: a.version.toString(),
  createdAt: a.createdAt,
});

export async function createAccount(q: Queryable, ownerId: string, currency: string): Promise<Account> {
  const { rows } = await q.query<AccountRow>(
    `INSERT INTO accounts (id, owner_id, currency, kind) VALUES ($1, $2, $3, 'user') RETURNING *`,
    [randomUUID(), ownerId, currency],
  );
  return toAccount(rows[0]!);
}

export async function getAccount(q: Queryable, id: string): Promise<Account | null> {
  const { rows } = await q.query<AccountRow>("SELECT * FROM accounts WHERE id = $1", [id]);
  return rows[0] ? toAccount(rows[0]) : null;
}

export async function getOwnedAccount(q: Queryable, id: string, ownerId: string): Promise<Account> {
  const acc = await getAccount(q, id);
  if (!acc) throw notFound("account");
  if (acc.ownerId !== ownerId) throw forbidden("account belongs to another user");
  return acc;
}

export async function listAccounts(q: Queryable, ownerId: string): Promise<Account[]> {
  const { rows } = await q.query<AccountRow>(
    "SELECT * FROM accounts WHERE owner_id = $1 AND kind = 'user' ORDER BY created_at",
    [ownerId],
  );
  return rows.map(toAccount);
}

/**
 * The system account for a currency represents money outside the platform
 * (bank / payment gateway). It may go negative: its balance is minus the
 * total amount deposited, which is what keeps the books summing to zero.
 */
export async function systemAccount(q: Queryable, currency: string): Promise<string> {
  await q.query(
    `INSERT INTO accounts (id, owner_id, currency, kind) VALUES ($1, 'system', $2, 'system')
     ON CONFLICT DO NOTHING`,
    [randomUUID(), currency],
  );
  const { rows } = await q.query<{ id: string }>(
    "SELECT id FROM accounts WHERE kind = 'system' AND currency = $1",
    [currency],
  );
  return rows[0]!.id;
}

export interface StatementLine {
  entryId: string;
  transferId: string;
  amount: string;
  balanceAfter: string;
  createdAt: string;
}

export async function statement(q: Queryable, accountId: string, limit: number, beforeId?: string) {
  const { rows } = await q.query<{
    id: unknown;
    transfer_id: string;
    amount: unknown;
    balance_after: unknown;
    created_at: unknown;
  }>(
    `SELECT id, transfer_id, amount, balance_after, created_at FROM ledger_entries
      WHERE account_id = $1 AND ($2::bigint IS NULL OR id < $2::bigint)
      ORDER BY id DESC LIMIT $3`,
    [accountId, beforeId ?? null, limit],
  );
  const lines: StatementLine[] = rows.map((r) => ({
    entryId: String(r.id),
    transferId: r.transfer_id,
    amount: toBig(r.amount).toString(),
    balanceAfter: toBig(r.balance_after).toString(),
    createdAt: new Date(r.created_at as string).toISOString(),
  }));
  return { lines, nextCursor: lines.length === limit ? lines[lines.length - 1]!.entryId : null };
}
