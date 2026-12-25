/**
 * Pure, deterministic risk rules — no I/O, so they are trivial to unit test
 * and to explain. The service around it loads history and records results.
 */

export interface RiskConfig {
  maxSingleAmount: bigint; // per transfer, minor units
  maxTransfersPerMinute: number; // velocity: count
  maxDailyAmount: bigint; // velocity: value over 24h
}

export interface RiskInput {
  amount: bigint;
  /** transfers by the same owner within 60 s of this one (excluding this one) */
  recentCount: number;
  /** approved amount by the same owner within 24 h of this one (excluding this one) */
  dailyApprovedAmount: bigint;
  /** age of the source account, in seconds, when the transfer was requested */
  sourceAccountAgeSec: number;
}

export interface RiskResult {
  decision: "APPROVED" | "REJECTED";
  reasons: string[];
}

export function evaluate(input: RiskInput, cfg: RiskConfig): RiskResult {
  const reasons: string[] = [];
  if (input.amount > cfg.maxSingleAmount) {
    reasons.push("amount_exceeds_single_limit");
  }
  if (input.recentCount >= cfg.maxTransfersPerMinute) {
    reasons.push("velocity_count_exceeded");
  }
  if (input.dailyApprovedAmount + input.amount > cfg.maxDailyAmount) {
    reasons.push("daily_amount_limit_exceeded");
  }
  // New accounts get a tighter single-transfer limit (a common anti-fraud rule).
  if (input.sourceAccountAgeSec < 60 && input.amount > cfg.maxSingleAmount / 10n) {
    reasons.push("new_account_large_transfer");
  }
  return { decision: reasons.length === 0 ? "APPROVED" : "REJECTED", reasons };
}
