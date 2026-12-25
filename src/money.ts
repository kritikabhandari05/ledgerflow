import { badRequest } from "./errors.js";

export const SUPPORTED_CURRENCIES = ["INR", "USD", "EUR", "GBP"] as const;
export type Currency = (typeof SUPPORTED_CURRENCIES)[number];

/**
 * Amounts travel as strings of integer MINOR units ("125050" = ₹1,250.50) and
 * live in memory as BigInt. Floats are never used for money: 0.1 + 0.2 !== 0.3.
 */
export function parseAmount(v: unknown): bigint {
  // Above 2^53 a JSON number has already lost precision, so only strings are safe there.
  const s = typeof v === "number" && Number.isSafeInteger(v) ? String(v) : v;
  if (typeof s !== "string" || !/^[1-9]\d{0,17}$/.test(s)) {
    throw badRequest("amount must be a positive integer number of minor units, e.g. \"125050\"");
  }
  return BigInt(s);
}

/** Converts a value returned by the database driver (string | number | bigint) to bigint. */
export function toBig(v: unknown): bigint {
  if (typeof v === "bigint") return v;
  if (typeof v === "number" || typeof v === "string") return BigInt(v);
  throw new TypeError(`cannot convert ${typeof v} to bigint`);
}

export function isCurrency(c: unknown): c is Currency {
  return typeof c === "string" && (SUPPORTED_CURRENCIES as readonly string[]).includes(c);
}

/** 125050n, "INR" -> "1250.50" (for humans / logs only). */
export function formatMinor(amount: bigint): string {
  const neg = amount < 0n;
  const abs = neg ? -amount : amount;
  const s = `${abs / 100n}.${(abs % 100n).toString().padStart(2, "0")}`;
  return neg ? `-${s}` : s;
}
