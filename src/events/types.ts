export const TOPICS = {
  transferRequested: "transfers.requested",
  riskDecision: "risk.decisions",
  transferSettled: "transfers.settled", // COMPLETED | REJECTED | FAILED
} as const;

export type Topic = (typeof TOPICS)[keyof typeof TOPICS];

/** Every message on the bus uses this envelope. `id` is used for de-duplication. */
export interface EventEnvelope<T = unknown> {
  id: string;
  type: string;
  occurredAt: string;
  data: T;
}

export interface TransferRequested {
  transferId: string;
  ownerId: string;
  fromAccountId: string;
  toAccountId: string;
  amount: string; // minor units
  currency: string;
}

export interface RiskDecision {
  transferId: string;
  decision: "APPROVED" | "REJECTED";
  reasons: string[];
}

export interface TransferSettled {
  transferId: string;
  status: "COMPLETED" | "REJECTED" | "FAILED";
  reason: string | null;
}
