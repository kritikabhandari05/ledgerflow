import { randomUUID } from "node:crypto";
import type { Logger } from "pino";
import type { Db, Queryable } from "../db/db.js";
import type { EventBus } from "../events/bus.js";
import type { EventEnvelope } from "../events/types.js";
import { metrics } from "../metrics.js";

/**
 * Writes an event to the outbox table. MUST be called with the same
 * transaction handle as the business change, so either both are committed
 * or neither is — no "saved to DB but event lost" (dual-write) bugs.
 */
export async function enqueue(q: Queryable, topic: string, key: string, type: string, data: unknown) {
  const event: EventEnvelope = { id: randomUUID(), type, occurredAt: new Date().toISOString(), data };
  await q.query("INSERT INTO outbox (id, topic, msg_key, payload) VALUES ($1, $2, $3, $4::jsonb)", [
    event.id,
    topic,
    key,
    JSON.stringify(event),
  ]);
  return event;
}

interface OutboxRow {
  id: string;
  topic: string;
  msg_key: string;
  payload: EventEnvelope | string;
}

/**
 * Polls the outbox and publishes unpublished rows in commit order.
 * `FOR UPDATE SKIP LOCKED` lets several relay instances run side by side
 * without publishing the same row twice concurrently.
 * Delivery is at-least-once: a crash after publish but before the UPDATE
 * republishes the batch, which consumers de-duplicate by event id.
 */
export class OutboxRelay {
  private timer: NodeJS.Timeout | null = null;
  private stopped = false;

  constructor(
    private db: Db,
    private bus: EventBus,
    private log: Logger,
    private batchSize = 100,
  ) {}

  /** Publishes one batch; returns the number of rows published. */
  async pollOnce(): Promise<number> {
    return this.db.tx(async (q) => {
      const { rows } = await q.query<OutboxRow>(
        `SELECT id, topic, msg_key, payload FROM outbox
          WHERE published_at IS NULL
          ORDER BY created_at
          LIMIT $1
          FOR UPDATE SKIP LOCKED`,
        [this.batchSize],
      );
      if (rows.length === 0) return 0;
      await this.bus.publish(
        rows.map((r) => ({
          topic: r.topic,
          key: r.msg_key,
          value: typeof r.payload === "string" ? (JSON.parse(r.payload) as EventEnvelope) : r.payload,
        })),
      );
      await q.query("UPDATE outbox SET published_at = now() WHERE id = ANY($1::uuid[])", [rows.map((r) => r.id)]);
      metrics.outboxPublished.inc(rows.length);
      return rows.length;
    });
  }

  start(intervalMs: number) {
    const loop = async () => {
      if (this.stopped) return;
      let delay = intervalMs;
      try {
        const n = await this.pollOnce();
        if (n === this.batchSize) delay = 0; // backlog: keep draining
      } catch (err) {
        this.log.error({ err }, "outbox relay error");
        delay = intervalMs * 10;
      }
      this.timer = setTimeout(loop, delay);
    };
    void loop();
  }

  stop() {
    this.stopped = true;
    if (this.timer) clearTimeout(this.timer);
  }
}

export async function pendingOutbox(db: Queryable): Promise<number> {
  const { rows } = await db.query<{ n: string | number }>("SELECT count(*) AS n FROM outbox WHERE published_at IS NULL");
  return Number(rows[0]?.n ?? 0);
}

/**
 * Inbox pattern: records that `consumer` processed `eventId` inside the
 * caller's transaction. Returns false if it was already processed, in which
 * case the caller must skip the event.
 */
export async function markProcessed(q: Queryable, consumer: string, eventId: string): Promise<boolean> {
  const { rows } = await q.query(
    `INSERT INTO processed_events (consumer, event_id) VALUES ($1, $2)
     ON CONFLICT DO NOTHING RETURNING event_id`,
    [consumer, eventId],
  );
  return rows.length === 1;
}
