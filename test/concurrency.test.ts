import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createAccount } from "../src/ledger/accounts.js";
import { reconcile } from "../src/ledger/reconciliation.js";
import { deposit, postTransfer, requestTransfer } from "../src/ledger/transfers.js";
import { createHarness, type Harness } from "./harness.js";

/**
 * Race conditions only show up with real parallel connections, so these
 * tests need a real Postgres:  TEST_DATABASE_URL=postgres://... npm test
 * (CI runs them against a Postgres service container.)
 */
const run = process.env.TEST_DATABASE_URL ? describe : describe.skip;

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
