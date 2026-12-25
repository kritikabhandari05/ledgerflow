import type { Logger } from "pino";
import type { Db } from "../db/db.js";
import type { EventBus } from "../events/bus.js";
import { TOPICS, type EventEnvelope, type RiskDecision, type TransferRequested } from "../events/types.js";
import { enqueue, markProcessed } from "../ledger/outbox.js";
import { metrics } from "../metrics.js";
import { toBig } from "../money.js";
import { evaluate, type RiskConfig } from "./engine.js";

export const RISK_CONSUMER = "risk-service";

/**
 * Consumes `transfers.requested`, evaluates the rules and emits
 * `risk.decisions`. Processing + dedupe + outbox write share one transaction,
 * so a redelivered event can never produce a second decision.
 */
export async function handleTransferRequested(db: Db, cfg: RiskConfig, event: EventEnvelope, log?: Logger) {
  const data = event.data as TransferRequested;
  await db.tx(async (q) => {
    if (!(await markProcessed(q, RISK_CONSUMER, event.id))) {
      metrics.eventsConsumed.inc({ consumer: RISK_CONSUMER, outcome: "duplicate" });
      return;
    }
    // One user's decisions are made one at a time. Without this, two risk
    // workers could both read the same count and both approve.
    await q.query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", [`risk:${data.ownerId}`]);
    const amount = BigInt(data.amount);
    // Time windows are measured from when the user asked, not from when we got
    // round to it. Otherwise a backlog after an outage looks like a burst.
    const at = event.occurredAt;
    const recent = await q.query<{ n: unknown }>(
      `SELECT count(*) AS n FROM risk_activity
        WHERE owner_id = $1 AND requested_at > $2::timestamptz - interval '60 seconds'
          AND requested_at < $2::timestamptz + interval '60 seconds'`,
      [data.ownerId, at],
    );
    const daily = await q.query<{ total: unknown }>(
      `SELECT COALESCE(SUM(amount), 0) AS total FROM risk_activity
        WHERE owner_id = $1 AND currency = $2 AND decision = 'APPROVED'
          AND requested_at > $3::timestamptz - interval '24 hours'
          AND requested_at < $3::timestamptz + interval '24 hours'`,
      [data.ownerId, data.currency, at],
    );
    const acct = await q.query<{ age: unknown }>(
      "SELECT EXTRACT(EPOCH FROM ($2::timestamptz - created_at)) AS age FROM accounts WHERE id = $1",
      [data.fromAccountId, at],
    );
    const result = evaluate(
      {
        amount,
        recentCount: Number(recent.rows[0]?.n ?? 0),
        dailyApprovedAmount: toBig(daily.rows[0]?.total ?? 0),
        sourceAccountAgeSec: Number(acct.rows[0]?.age ?? 0),
      },
      cfg,
    );
    await q.query(
      `INSERT INTO risk_activity (transfer_id, owner_id, amount, currency, decision, reasons, requested_at)
       VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::timestamptz) ON CONFLICT DO NOTHING`,
      [data.transferId, data.ownerId, data.amount, data.currency, result.decision, JSON.stringify(result.reasons), at],
    );
    const decision: RiskDecision = { transferId: data.transferId, ...result };
    await enqueue(q, TOPICS.riskDecision, data.transferId, "risk.decision", decision);
    metrics.riskDecisions.inc({ decision: result.decision });
    metrics.eventsConsumed.inc({ consumer: RISK_CONSUMER, outcome: "processed" });
    log?.info({ transferId: data.transferId, ...result }, "risk decision");
  });
}

export async function startRiskService(db: Db, bus: EventBus, cfg: RiskConfig, log: Logger) {
  await bus.subscribe(TOPICS.transferRequested, RISK_CONSUMER, (e) => handleTransferRequested(db, cfg, e, log));
}
