import { describe, expect, it } from "vitest";
import { formatMinor, parseAmount } from "../src/money.js";
import { evaluate } from "../src/risk/engine.js";
import { isTransient } from "../src/errors.js";
import { InMemoryBus } from "../src/events/bus.js";
import { parseEnvelope } from "../src/events/kafka.js";

describe("money", () => {
  it("parses minor units as bigint", () => {
    expect(parseAmount("125050")).toBe(125050n);
    expect(parseAmount(42)).toBe(42n);
    expect(parseAmount("900000000000000000")).toBe(900000000000000000n); // beyond Number.MAX_SAFE_INTEGER
  });

  it.each(["0", "-5", "12.5", "1e3", "abc", "", "007"])("rejects %s", (v) => {
    expect(() => parseAmount(v)).toThrow();
  });

  it("rejects JSON numbers too large to be exact", () => {
    expect(() => parseAmount(9007199254740993)).toThrow();
  });

  it("formats for humans", () => {
    expect(formatMinor(125050n)).toBe("1250.50");
    expect(formatMinor(-5n)).toBe("-0.05");
  });
});

describe("risk engine", () => {
  const cfg = { maxSingleAmount: 1_000_00n, maxTransfersPerMinute: 3, maxDailyAmount: 2_000_00n };
  const base = { amount: 10_00n, recentCount: 0, dailyApprovedAmount: 0n, sourceAccountAgeSec: 3600 };

  it("approves a normal transfer", () => {
    expect(evaluate(base, cfg)).toEqual({ decision: "APPROVED", reasons: [] });
  });
  it("rejects above the single-transfer limit", () => {
    expect(evaluate({ ...base, amount: 1_000_01n }, cfg).reasons).toContain("amount_exceeds_single_limit");
  });
  it("rejects on velocity", () => {
    expect(evaluate({ ...base, recentCount: 3 }, cfg).reasons).toContain("velocity_count_exceeded");
  });
  it("rejects when the daily limit would be exceeded", () => {
    expect(evaluate({ ...base, dailyApprovedAmount: 1_995_00n }, cfg).reasons).toContain("daily_amount_limit_exceeded");
  });
  it("is stricter for brand-new accounts", () => {
    const r = evaluate({ ...base, amount: 200_00n, sourceAccountAgeSec: 5 }, cfg);
    expect(r.reasons).toEqual(["new_account_large_transfer"]);
  });
});

describe("in-memory bus", () => {
  it("delivers to every consumer group and retries failures before dead-lettering", async () => {
    const bus = new InMemoryBus(undefined, 1);
    const a: string[] = [];
    let attempts = 0;
    await bus.subscribe("t", "g1", async (e) => void a.push(e.id));
    await bus.subscribe("t", "g2", async () => {
      attempts++;
      throw new Error("boom");
    });
    await bus.publish([{ topic: "t", key: "k", value: { id: "e1", type: "x", occurredAt: "", data: {} } }]);
    await bus.idle();
    expect(a).toEqual(["e1"]);
    expect(attempts).toBe(5);
    expect(bus.deadLetters.map((m) => m.topic)).toEqual(["t.dlq"]);
  });
});

describe("kafka messages", () => {
  it("reads a valid event", () => {
    const e = { id: "e1", type: "x", occurredAt: "", data: { a: 1 } };
    expect(parseEnvelope(Buffer.from(JSON.stringify(e)))).toEqual(e);
  });
  it.each(["{not json", "", "null", "42", "{}", '{"id":"e1"}'])("treats %j as unreadable", (v) => {
    expect(parseEnvelope(Buffer.from(v))).toBeNull();
  });
  it("tells a database outage from a bad message", () => {
    expect(isTransient(Object.assign(new Error("x"), { code: "ECONNREFUSED" }))).toBe(true);
    expect(isTransient(new Error("Connection terminated unexpectedly"))).toBe(true);
    expect(isTransient(Object.assign(new Error("x"), { code: "23505" }))).toBe(false);
    expect(isTransient(new Error("transfer not found"))).toBe(false);
  });
});
