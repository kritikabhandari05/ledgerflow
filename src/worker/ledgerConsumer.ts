import type { Logger } from "pino";
import type { Db } from "../db/db.js";
import type { EventBus } from "../events/bus.js";
import { TOPICS, type EventEnvelope, type RiskDecision } from "../events/types.js";
import { markProcessed } from "../ledger/outbox.js";
import { postTransfer, settle } from "../ledger/transfers.js";
import { metrics } from "../metrics.js";

export const LEDGER_CONSUMER = "ledger-poster";

/**
 * Step 3 of the saga: on an APPROVED decision, post the transfer (move the
 * money); on REJECTED, finalise it as REJECTED. Dedupe, posting and the
 * outgoing `transfers.settled` event all commit atomically.
 */
export async function handleRiskDecision(db: Db, event: EventEnvelope, log?: Logger) {
  const d = event.data as RiskDecision;
  await db.tx(async (q) => {
    if (!(await markProcessed(q, LEDGER_CONSUMER, event.id))) {
      metrics.eventsConsumed.inc({ consumer: LEDGER_CONSUMER, outcome: "duplicate" });
      return;
    }
    if (d.decision === "APPROVED") {
      const status = await postTransfer(q, d.transferId);
      log?.info({ transferId: d.transferId, status }, "transfer posted");
    } else {
      await settle(q, d.transferId, "REJECTED", d.reasons.join(","));
      log?.info({ transferId: d.transferId, reasons: d.reasons }, "transfer rejected");
    }
    metrics.eventsConsumed.inc({ consumer: LEDGER_CONSUMER, outcome: "processed" });
  });
}

export async function startLedgerConsumer(db: Db, bus: EventBus, log: Logger) {
  await bus.subscribe(TOPICS.riskDecision, LEDGER_CONSUMER, (e) => handleRiskDecision(db, e, log));
}
