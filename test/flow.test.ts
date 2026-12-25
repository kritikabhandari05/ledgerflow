import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { handleRiskDecision } from "../src/worker/ledgerConsumer.js";
import { handleTransferRequested } from "../src/risk/service.js";
import { authz, createHarness, type Harness } from "./harness.js";

let h: Harness;
let alice: string;
let bob: string;

beforeEach(async () => {
  h = await createHarness();
  alice = await h.token("alice");
  bob = await h.token("bob");
});
afterEach(async () => h.close());

async function openAccount(token: string, currency = "INR") {
  const r = await h.app.inject({ method: "POST", url: "/v1/accounts", headers: authz(token), payload: { currency } });
  expect(r.statusCode).toBe(201);
  return r.json().id as string;
}

async function fund(token: string, accountId: string, amount: string, key: string = crypto.randomUUID()) {
  return h.app.inject({
    method: "POST",
    url: `/v1/accounts/${accountId}/deposits`,
    headers: authz(token, { "idempotency-key": key }),
    payload: { amount, currency: "INR" },
  });
}

async function transfer(token: string, body: Record<string, unknown>, key: string = crypto.randomUUID()) {
  return h.app.inject({ method: "POST", url: "/v1/transfers", headers: authz(token, { "idempotency-key": key }), payload: body });
}

async function balance(token: string, id: string) {
  return (await h.app.inject({ method: "GET", url: `/v1/accounts/${id}`, headers: authz(token) })).json().balance as string;
}

async function status(token: string, id: string) {
  return (await h.app.inject({ method: "GET", url: `/v1/transfers/${id}`, headers: authz(token) })).json();
}

async function reconciliation() {
  const admin = await h.token("ops", "admin");
  return (await h.app.inject({ method: "GET", url: "/v1/admin/reconciliation", headers: authz(admin) })).json();
}

describe("transfer saga", () => {
  it("moves money through request → risk approval → ledger posting", async () => {
    const a = await openAccount(alice);
    const b = await openAccount(bob);
    expect((await fund(alice, a, "50000")).statusCode).toBe(201);

    const r = await transfer(alice, { fromAccountId: a, toAccountId: b, amount: "12550", currency: "INR", reference: "rent" });
    expect(r.statusCode).toBe(202);
    expect(r.json().status).toBe("PENDING");

    await h.settle();
    expect((await status(alice, r.json().id)).status).toBe("COMPLETED");
    expect(await balance(alice, a)).toBe("37450");
    expect(await balance(bob, b)).toBe("12550");

    const st = (await h.app.inject({ method: "GET", url: `/v1/accounts/${a}/statement`, headers: authz(alice) })).json();
    expect(st.lines.map((l: { amount: string }) => l.amount)).toEqual(["-12550", "50000"]);

    const rec = await reconciliation();
    expect(rec.ok).toBe(true);
    expect(rec.entrySumByCurrency.INR).toBe("0");
  });

  it("fails with insufficient funds and moves nothing", async () => {
    const a = await openAccount(alice);
    const b = await openAccount(bob);
    await fund(alice, a, "1000");
    const r = await transfer(alice, { fromAccountId: a, toAccountId: b, amount: "1001", currency: "INR" });
    await h.settle();
    const t = await status(alice, r.json().id);
    expect(t.status).toBe("FAILED");
    expect(t.failureReason).toBe("insufficient_funds");
    expect(await balance(alice, a)).toBe("1000");
    expect((await reconciliation()).ok).toBe(true);
  });

  it("is rejected by the risk engine above the limit", async () => {
    const a = await openAccount(alice);
    const b = await openAccount(bob);
    await fund(alice, a, "5000000");
    const r = await transfer(alice, { fromAccountId: a, toAccountId: b, amount: "2000000", currency: "INR" });
    await h.settle();
    const t = await status(alice, r.json().id);
    expect(t.status).toBe("REJECTED");
    expect(t.failureReason).toContain("amount_exceeds_single_limit");
    expect(await balance(bob, b)).toBe("0");
  });

  it("rejects bursts via the velocity rule", async () => {
    const a = await openAccount(alice);
    const b = await openAccount(bob);
    await fund(alice, a, "100000");
    const ids: string[] = [];
    for (let i = 0; i < 7; i++) {
      ids.push((await transfer(alice, { fromAccountId: a, toAccountId: b, amount: "100", currency: "INR" })).json().id);
    }
    await h.settle();
    const statuses = await Promise.all(ids.map(async (id) => (await status(alice, id)).status));
    expect(statuses.filter((s) => s === "COMPLETED")).toHaveLength(5);
    expect(statuses.filter((s) => s === "REJECTED")).toHaveLength(2);
  });
});

describe("idempotency", () => {
  it("replays the original response for a retried request", async () => {
    const a = await openAccount(alice);
    const b = await openAccount(bob);
    await fund(alice, a, "10000");
    const body = { fromAccountId: a, toAccountId: b, amount: "500", currency: "INR" };
    const first = await transfer(alice, body, "key-1");
    const retry = await transfer(alice, body, "key-1");
    expect(retry.statusCode).toBe(202);
    expect(retry.headers["idempotent-replayed"]).toBe("true");
    expect(retry.json().id).toBe(first.json().id);
    await h.settle();
    expect(await balance(alice, a)).toBe("9500"); // charged once
  });

  it("refuses to reuse a key for a different request", async () => {
    const a = await openAccount(alice);
    const b = await openAccount(bob);
    await fund(alice, a, "10000");
    await transfer(alice, { fromAccountId: a, toAccountId: b, amount: "500", currency: "INR" }, "key-2");
    const r = await transfer(alice, { fromAccountId: a, toAccountId: b, amount: "600", currency: "INR" }, "key-2");
    expect(r.statusCode).toBe(422);
    expect(r.json().error).toBe("idempotency_key_reused");
  });

  it("scopes keys per user", async () => {
    const a = await openAccount(alice);
    const b = await openAccount(bob);
    expect((await fund(alice, a, "100", "shared")).statusCode).toBe(201);
    expect((await fund(bob, b, "100", "shared")).statusCode).toBe(201);
  });

  it("requires the header", async () => {
    const a = await openAccount(alice);
    const r = await h.app.inject({
      method: "POST",
      url: `/v1/accounts/${a}/deposits`,
      headers: authz(alice),
      payload: { amount: "1", currency: "INR" },
    });
    expect(r.statusCode).toBe(400);
  });
});

describe("refunds", () => {
  let a: string; // alice pays from here
  let b: string; // bob (the merchant) is paid here

  /** Alice pays Bob and the payment completes. Returns its id. */
  async function paid(amount = "1000") {
    a = await openAccount(alice);
    b = await openAccount(bob);
    await fund(alice, a, "10000");
    const r = await transfer(alice, { fromAccountId: a, toAccountId: b, amount, currency: "INR" });
    await h.settle();
    return r.json().id as string;
  }

  const refund = (token: string, id: string, payload: Record<string, unknown> = {}, key: string = crypto.randomUUID()) =>
    h.app.inject({ method: "POST", url: `/v1/transfers/${id}/refunds`, headers: authz(token, { "idempotency-key": key }), payload });

  it("refunds in full when no amount is given", async () => {
    const id = await paid();
    const r = await refund(bob, id, { reason: "out of stock" });
    expect(r.statusCode).toBe(201);
    expect(r.json()).toMatchObject({ kind: "refund", status: "COMPLETED", amount: "1000", refundOf: id, reference: "out of stock" });
    expect(await balance(alice, a)).toBe("10000");
    expect(await balance(bob, b)).toBe("0");
    expect(await status(alice, id)).toMatchObject({ status: "COMPLETED", refundedAmount: "1000" });
    expect((await reconciliation()).ok).toBe(true);
  });

  it("allows partial refunds up to the original amount, and no further", async () => {
    const id = await paid();
    expect((await refund(bob, id, { amount: "300" })).statusCode).toBe(201);
    expect((await refund(bob, id, { amount: "200" })).statusCode).toBe(201);
    const over = await refund(bob, id, { amount: "501" });
    expect(over.statusCode).toBe(422);
    expect(over.json().error).toBe("refund_exceeds_remaining");

    const history = (await h.app.inject({ method: "GET", url: `/v1/transfers/${id}/refunds`, headers: authz(alice) })).json();
    expect(history).toMatchObject({ refundedAmount: "500", remainingAmount: "500" });
    expect(history.items.map((i: { amount: string }) => i.amount)).toEqual(["300", "200"]);

    expect((await refund(bob, id)).json().amount).toBe("500"); // whatever is left
    const again = await refund(bob, id);
    expect(again.statusCode).toBe(409);
    expect(again.json().error).toBe("already_refunded");
    expect(await balance(alice, a)).toBe("10000");
    expect((await reconciliation()).ok).toBe(true);
  });

  it("refunds once when the same request is retried", async () => {
    const id = await paid();
    const first = await refund(bob, id, { amount: "400" }, "refund-1");
    const retry = await refund(bob, id, { amount: "400" }, "refund-1");
    expect(retry.headers["idempotent-replayed"]).toBe("true");
    expect(retry.json().id).toBe(first.json().id);
    expect(await balance(bob, b)).toBe("600");
  });

  it("lets only the receiver refund, and hides the transfer from strangers", async () => {
    const id = await paid();
    expect((await refund(alice, id)).statusCode).toBe(403);
    const carol = await h.token("carol");
    expect((await refund(carol, id)).statusCode).toBe(404);
    expect((await h.app.inject({ method: "GET", url: `/v1/transfers/${id}/refunds`, headers: authz(carol) })).statusCode).toBe(404);
    expect(await balance(bob, b)).toBe("1000");
  });

  it("changes nothing if the receiver has spent the money, and can be retried after a top-up", async () => {
    const id = await paid();
    await transfer(bob, { fromAccountId: b, toAccountId: a, amount: "900", currency: "INR" });
    await h.settle();
    const r = await refund(bob, id, {}, "retry-me");
    expect(r.statusCode).toBe(422);
    expect(r.json().error).toBe("insufficient_funds");
    expect(await balance(bob, b)).toBe("100");
    expect((await status(alice, id)).refundedAmount).toBe("0");

    await fund(bob, b, "900");
    expect((await refund(bob, id, {}, "retry-me")).statusCode).toBe(201);
    expect((await reconciliation()).ok).toBe(true);
  });

  it("refuses to refund a pending transfer, a deposit or another refund", async () => {
    const id = await paid();
    const pending = await transfer(alice, { fromAccountId: a, toAccountId: b, amount: "5", currency: "INR" });
    expect((await refund(bob, pending.json().id)).statusCode).toBe(409);
    const dep = await fund(alice, a, "50");
    expect((await refund(alice, dep.json().id)).statusCode).toBe(409);
    const ref = await refund(bob, id);
    expect((await refund(alice, ref.json().id)).statusCode).toBe(409);
  });

  it("is audited by reconciliation", async () => {
    const id = await paid();
    await refund(bob, id, { amount: "300" });
    await h.db.query("UPDATE transfers SET refunded_amount = 100 WHERE id = $1", [id]); // simulate a bug
    const report = await reconciliation();
    expect(report.ok).toBe(false);
    expect(report.refundMismatches).toEqual([id]);
  });
});

describe("risk after an outage", () => {
  it("judges a backlog by when transfers were requested, not when they are processed", async () => {
    const mk = (i: number, occurredAt: string) => ({
      id: crypto.randomUUID(),
      type: "transfer.requested",
      occurredAt,
      data: { transferId: crypto.randomUUID(), ownerId: "dave", fromAccountId: crypto.randomUUID(), toAccountId: crypto.randomUUID(), amount: String(i + 1), currency: "INR" },
    });
    const cfg = { maxSingleAmount: 1000n, maxTransfersPerMinute: 5, maxDailyAmount: 100000n };
    const start = Date.now() - 3600_000;
    // 12 transfers requested 30 s apart, all handled now in one go
    for (let i = 0; i < 12; i++) {
      await handleTransferRequested(h.db, cfg, mk(i, new Date(start + i * 30_000).toISOString()));
    }
    const { rows } = await h.db.query<{ decision: string }>("SELECT decision FROM risk_activity WHERE owner_id = 'dave'");
    expect(rows).toHaveLength(12);
    expect(rows.every((r) => r.decision === "APPROVED")).toBe(true);
  });
});

describe("exactly-once processing", () => {
  it("ignores a redelivered risk decision (at-least-once delivery)", async () => {
    const a = await openAccount(alice);
    const b = await openAccount(bob);
    await fund(alice, a, "10000");
    await transfer(alice, { fromAccountId: a, toAccountId: b, amount: "700", currency: "INR" });
    await h.settle();
    const decision = h.bus.published.find((m) => m.topic === "risk.decisions")!.value;
    await handleRiskDecision(h.db, decision); // Kafka redelivers the same event
    await handleRiskDecision(h.db, decision);
    expect(await balance(alice, a)).toBe("9300");
    expect((await reconciliation()).ok).toBe(true);
  });
});

describe("authorization & validation", () => {
  it("requires a token", async () => {
    expect((await h.app.inject({ method: "GET", url: "/v1/accounts" })).statusCode).toBe(401);
  });

  it("forbids spending from someone else's account", async () => {
    const a = await openAccount(alice);
    const b = await openAccount(bob);
    await fund(alice, a, "1000");
    const r = await transfer(bob, { fromAccountId: a, toAccountId: b, amount: "10", currency: "INR" });
    expect(r.statusCode).toBe(403);
  });

  it("hides other users' transfers", async () => {
    const a = await openAccount(alice);
    const b = await openAccount(bob);
    await fund(alice, a, "1000");
    const r = await transfer(alice, { fromAccountId: a, toAccountId: b, amount: "10", currency: "INR" });
    const peek = await h.app.inject({ method: "GET", url: `/v1/transfers/${r.json().id}`, headers: authz(bob) });
    expect(peek.statusCode).toBe(404);
  });

  it("rejects currency mismatches and bad amounts", async () => {
    const a = await openAccount(alice, "INR");
    const u = await openAccount(bob, "USD");
    expect((await transfer(alice, { fromAccountId: a, toAccountId: u, amount: "10", currency: "INR" })).statusCode).toBe(422);
    expect((await transfer(alice, { fromAccountId: a, toAccountId: u, amount: "10.5", currency: "INR" })).statusCode).toBe(400);
    expect((await transfer(alice, { fromAccountId: a, toAccountId: a, amount: "10", currency: "INR" })).statusCode).toBe(400);
    expect((await h.app.inject({ method: "POST", url: "/v1/accounts", headers: authz(alice), payload: { currency: "XYZ" } })).statusCode).toBe(400);
  });

  it("restricts reconciliation to admins", async () => {
    const r = await h.app.inject({ method: "GET", url: "/v1/admin/reconciliation", headers: authz(alice) });
    expect(r.statusCode).toBe(403);
  });

  it("exposes prometheus metrics", async () => {
    const r = await h.app.inject({ method: "GET", url: "/metrics" });
    expect(r.statusCode).toBe(200);
    expect(r.body).toContain("http_request_duration_seconds");
  });
});

describe("rate limiting", () => {
  it("returns 429 once a user exceeds the limit", async () => {
    const limited = await createHarness({ RATE_LIMIT_PER_MINUTE: "5" });
    try {
      const t = await limited.token("carol");
      const codes: number[] = [];
      for (let i = 0; i < 7; i++) {
        codes.push((await limited.app.inject({ method: "GET", url: "/v1/accounts", headers: authz(t) })).statusCode);
      }
      expect(codes).toContain(429);
    } finally {
      await limited.close();
    }
  });

  it("doesn't let a forged token use up someone else's quota", async () => {
    const limited = await createHarness({ RATE_LIMIT_PER_MINUTE: "5" });
    try {
      const real = await limited.token("carol");
      const [header, payload] = real.split(".");
      const forged = `${header}.${payload}.not-a-valid-signature`;
      for (let i = 0; i < 10; i++) await limited.app.inject({ method: "GET", url: "/v1/accounts", headers: authz(forged) });
      expect((await limited.app.inject({ method: "GET", url: "/v1/accounts", headers: authz(real) })).statusCode).toBe(200);
    } finally {
      await limited.close();
    }
  });
});
