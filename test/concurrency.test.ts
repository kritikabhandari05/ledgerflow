import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createAccount } from "../src/ledger/accounts.js";
import { reconcile } from "../src/ledger/reconciliation.js";
import { deposit, postTransfer, refundTransfer, requestTransfer } from "../src/ledger/transfers.js";
import { handleTransferRequested } from "../src/risk/service.js";
import { createHarness, type Harness } from "./harness.js";

/**
 * Race conditions only show up with real parallel connections, so these
 * tests need a real Postgres:  TEST_DATABASE_URL=postgres://... npm test
 * (CI runs them against a Postgres service container.)
 */
const run = process.env.TEST_DATABASE_URL ? describe : describe.skip;

/** How many deadlocks Postgres has broken in this database so far. */
async function deadlocks(h: Harness): Promise<number> {
  await new Promise((r) => setTimeout(r, 1200)); // backends report statistics about once a second
  const { rows } = await h.db.query<{ n: string }>("SELECT deadlocks AS n FROM pg_stat_database WHERE datname = current_database()");
  return Number(rows[0]!.n);
}

run("concurrency (real Postgres)", () => {
  let h: Harness;
  beforeAll(async () => {
    h = await createHarness();
  });
  afterAll(async () => h.close());

  it("never overdraws an account under 100 concurrent debits", async () => {
    const from = await createAccount(h.db, "racer", "INR");
    const to = await createAccount(h.db, "sink", "INR");
    await h.db.tx((q) => deposit(q, "racer", from.id, 1000n, "INR")); // enough for exactly 10 x 100

    const ids: string[] = [];
    for (let i = 0; i < 100; i++) {
      const r = await h.db.tx((q) =>
        requestTransfer(q, "racer", { fromAccountId: from.id, toAccountId: to.id, amount: 100n, currency: "INR" }),
      );
      ids.push((r.body as { id: string }).id);
    }
    // Post all 100 at once on separate connections.
    const results = await Promise.all(ids.map((id) => h.db.tx((q) => postTransfer(q, id))));
    expect(results.filter((s) => s === "COMPLETED")).toHaveLength(10);
    expect(results.filter((s) => s === "FAILED")).toHaveLength(90);
    expect((await reconcile(h.db)).ok).toBe(true);
  });

  it("does not deadlock on opposing transfers (A→B and B→A)", async () => {
    const a = await createAccount(h.db, "x", "INR");
    const b = await createAccount(h.db, "y", "INR");
    await h.db.tx((q) => deposit(q, "x", a.id, 100000n, "INR"));
    await h.db.tx((q) => deposit(q, "y", b.id, 100000n, "INR"));
    const ids: string[] = [];
    for (let i = 0; i < 50; i++) {
      const [owner, f, t] = i % 2 === 0 ? ["x", a.id, b.id] : ["y", b.id, a.id];
      const r = await h.db.tx((q) => requestTransfer(q, owner!, { fromAccountId: f!, toAccountId: t!, amount: 10n, currency: "INR" }));
      ids.push((r.body as { id: string }).id);
    }
    const results = await Promise.all(ids.map((id) => h.db.tx((q) => postTransfer(q, id))));
    expect(results.every((s) => s === "COMPLETED")).toBe(true);
    expect((await reconcile(h.db)).ok).toBe(true);
  });

  it("does not deadlock on simultaneous deposits", async () => {
    // Every deposit debits the same system account. Inserting the transfer row takes a
    // FOR KEY SHARE lock on it (foreign key check), so posting must not ask for FOR UPDATE.
    const N = 20;
    const accounts = await Promise.all(Array.from({ length: N }, (_, i) => createAccount(h.db, `saver-${i}`, "INR")));
    const before = await deadlocks(h);
    const results = await Promise.allSettled(
      accounts.map((a) => h.db.tx((q) => deposit(q, a.ownerId, a.id, 500n, "INR"))),
    );
    expect(results.filter((r) => r.status === "rejected")).toHaveLength(0);
    // Retries can hide a deadlock, so also check that Postgres never detected one.
    expect(await deadlocks(h)).toBe(before);
    expect((await reconcile(h.db)).ok).toBe(true);
  });

  it("never refunds more than the original when refunds race", async () => {
    const from = await createAccount(h.db, "buyer", "INR");
    const to = await createAccount(h.db, "shop", "INR");
    await h.db.tx((q) => deposit(q, "buyer", from.id, 1000n, "INR"));
    await h.db.tx((q) => deposit(q, "shop", to.id, 5000n, "INR")); // enough to over-refund if the check were wrong
    const t = await h.db.tx((q) =>
      requestTransfer(q, "buyer", { fromAccountId: from.id, toAccountId: to.id, amount: 1000n, currency: "INR" }),
    );
    const id = (t.body as { id: string }).id;
    await h.db.tx((q) => postTransfer(q, id));

    // 20 refunds of 300 at once: only 3 fit into 1000
    const results = await Promise.allSettled(
      Array.from({ length: 20 }, () => h.db.tx((q) => refundTransfer(q, "shop", id, 300n))),
    );
    expect(results.filter((r) => r.status === "fulfilled")).toHaveLength(3);
    const codes = results.flatMap((r) => (r.status === "rejected" ? [(r.reason as { code: string }).code] : []));
    expect(new Set(codes)).toEqual(new Set(["refund_exceeds_remaining"]));
    const { rows } = await h.db.query<{ balance: string }>("SELECT balance FROM accounts WHERE id = $1", [from.id]);
    expect(rows[0]!.balance).toBe("900");
    expect((await reconcile(h.db)).ok).toBe(true);
  });

  it("applies the velocity limit exactly, even with parallel risk workers", async () => {
    const cfg = { maxSingleAmount: 100000n, maxTransfersPerMinute: 5, maxDailyAmount: 1000000n };
    const acc = await createAccount(h.db, "burst", "INR");
    await Promise.all(
      Array.from({ length: 15 }, () =>
        handleTransferRequested(h.db, cfg, {
          id: crypto.randomUUID(),
          type: "transfer.requested",
          occurredAt: new Date().toISOString(),
          data: { transferId: crypto.randomUUID(), ownerId: "burst", fromAccountId: acc.id, toAccountId: acc.id, amount: "1", currency: "INR" },
        }),
      ),
    );
    const { rows } = await h.db.query<{ n: string }>(
      "SELECT count(*) AS n FROM risk_activity WHERE owner_id = 'burst' AND decision = 'APPROVED'",
    );
    expect(Number(rows[0]!.n)).toBe(5);
  });

  it("charges once for 20 concurrent requests with the same idempotency key", async () => {
    const from = await createAccount(h.db, "dup", "INR");
    const to = await createAccount(h.db, "dup2", "INR");
    await h.db.tx((q) => deposit(q, "dup", from.id, 10000n, "INR"));
    const token = await h.token("dup");
    const body = { fromAccountId: from.id, toAccountId: to.id, amount: "100", currency: "INR" };
    const responses = await Promise.all(
      Array.from({ length: 20 }, () =>
        h.app.inject({
          method: "POST",
          url: "/v1/transfers",
          headers: { authorization: `Bearer ${token}`, "idempotency-key": "same-key" },
          payload: body,
        }),
      ),
    );
    const ids = new Set(responses.map((r) => r.json().id));
    expect(ids.size).toBe(1);
    await h.settle();
    const { rows } = await h.db.query<{ n: string }>("SELECT count(*) AS n FROM transfers WHERE owner_id = 'dup' AND kind = 'transfer'");
    expect(Number(rows[0]!.n)).toBe(1);
  });
});
