import type { Queryable } from "../db/db.js";
import { toBig } from "../money.js";

export interface ReconciliationReport {
  ok: boolean;
  checkedAt: string;
  /** Sum of every ledger entry per currency. Double-entry => must be 0. */
  entrySumByCurrency: Record<string, string>;
  /** Accounts whose stored balance differs from the sum of their entries. */
  balanceMismatches: { accountId: string; stored: string; fromEntries: string }[];
  /** Completed transfers that don't have exactly one debit and one credit. */
  malformedTransfers: string[];
  /** User accounts with a negative balance (should be impossible). */
  negativeUserAccounts: string[];
  /** Transfers whose refunds don't add up, exceed the original, or went to the wrong accounts. */
  refundMismatches: string[];
}

/**
 * Independent audit of the books. Run it after load tests, chaos tests or on
 * a schedule: any non-empty list means a bug that lost or created money.
 */
export async function reconcile(q: Queryable): Promise<ReconciliationReport> {
  const sums = await q.query<{ currency: string; total: unknown }>(
    "SELECT currency, COALESCE(SUM(amount), 0) AS total FROM ledger_entries GROUP BY currency",
  );
  const entrySumByCurrency: Record<string, string> = {};
  for (const r of sums.rows) entrySumByCurrency[r.currency.trim()] = toBig(r.total).toString();

  const mism = await q.query<{ id: string; balance: unknown; entries: unknown }>(
    `SELECT a.id, a.balance, COALESCE(SUM(e.amount), 0) AS entries
       FROM accounts a LEFT JOIN ledger_entries e ON e.account_id = a.id
      GROUP BY a.id, a.balance
     HAVING a.balance <> COALESCE(SUM(e.amount), 0)`,
  );
  const malformed = await q.query<{ id: string }>(
    `SELECT t.id FROM transfers t LEFT JOIN ledger_entries e ON e.transfer_id = t.id
      WHERE t.status = 'COMPLETED'
      GROUP BY t.id, t.amount
     HAVING COUNT(e.id) <> 2 OR COALESCE(SUM(e.amount), 0) <> 0
         OR COALESCE(MAX(e.amount), 0) <> t.amount`,
  );
  const negative = await q.query<{ id: string }>("SELECT id FROM accounts WHERE kind = 'user' AND balance < 0");

  const refunds = await q.query<{ id: string }>(
    `SELECT o.id FROM transfers o LEFT JOIN transfers r ON r.refund_of = o.id AND r.status = 'COMPLETED'
      WHERE o.refunded_amount <> 0 OR r.id IS NOT NULL
      GROUP BY o.id, o.amount, o.refunded_amount
     HAVING COALESCE(SUM(r.amount), 0) <> o.refunded_amount
         OR COALESCE(SUM(r.amount), 0) > o.amount
         OR bool_or(r.from_account_id <> o.to_account_id OR r.to_account_id <> o.from_account_id OR r.currency <> o.currency)`,
  );

  const report: ReconciliationReport = {
    ok: false,
    checkedAt: new Date().toISOString(),
    entrySumByCurrency,
    balanceMismatches: mism.rows.map((r) => ({
      accountId: r.id,
      stored: toBig(r.balance).toString(),
      fromEntries: toBig(r.entries).toString(),
    })),
    malformedTransfers: malformed.rows.map((r) => r.id),
    negativeUserAccounts: negative.rows.map((r) => r.id),
    refundMismatches: refunds.rows.map((r) => r.id),
  };
  report.ok =
    Object.values(entrySumByCurrency).every((v) => v === "0") &&
    report.balanceMismatches.length === 0 &&
    report.malformedTransfers.length === 0 &&
    report.negativeUserAccounts.length === 0 &&
    report.refundMismatches.length === 0;
  return report;
}
