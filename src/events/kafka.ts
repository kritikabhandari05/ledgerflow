import { Kafka, logLevel, type Consumer, type Producer } from "kafkajs";
import type { Logger } from "pino";
import { MAX_ATTEMPTS, type EventBus, type Handler, type OutgoingMessage } from "./bus.js";
import { isTransient } from "../errors.js";
import { TOPICS, type EventEnvelope } from "./types.js";

/**
 * Kafka-backed bus.
 *  - Producer is idempotent (enable.idempotence) with acks=all, so a retry
 *    after a network blip never duplicates a message inside Kafka.
 *  - Messages with the same key land in the same partition and are consumed in
 *    order. Requests are keyed by owner, later events by transferId.
 *  - Offsets are committed only after the handler succeeds (at-least-once).
 *    Handlers de-duplicate with the processed_events table.
 *  - After MAX_ATTEMPTS failures a message goes to `<topic>.dlq` so one bad
 *    message cannot block its partition forever. Messages that aren't valid
 *    JSON go there straight away, unchanged.
 *  - If the database is unreachable the message isn't at fault, so it is
 *    retried until the database is back instead of being dead-lettered.
 */
export class KafkaBus implements EventBus {
  private kafka: Kafka;
  private producer: Producer;
  private consumers: Consumer[] = [];
  private connected = false;
  private crashed = false;
  private closing = false;

  constructor(
    brokers: string[],
    clientId: string,
    private log: Logger,
  ) {
    this.kafka = new Kafka({ clientId, brokers, logLevel: logLevel.WARN });
    this.producer = this.kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
  }

  private topicsReady: Promise<void> | null = null;

  /** Creates the application topics (and their DLQs) if they don't exist yet. */
  ensureTopics(topics: string[], partitions = 6, replicationFactor = 1): Promise<void> {
    if (!this.topicsReady) {
      this.topicsReady = (async () => {
        const admin = this.kafka.admin();
        await admin.connect();
        try {
          const existing = new Set(await admin.listTopics());
          const missing = topics.flatMap((t) => [t, `${t}.dlq`]).filter((t) => !existing.has(t));
          if (missing.length > 0) {
            await admin.createTopics({
              waitForLeaders: true,
              topics: missing.map((topic) => ({ topic, numPartitions: partitions, replicationFactor })),
            });
            this.log.info({ topics: missing }, "created kafka topics");
          }
        } finally {
          await admin.disconnect();
        }
      })();
    }
    return this.topicsReady;
  }

  private async ensureProducer() {
    await this.ensureTopics(Object.values(TOPICS));
    if (!this.connected) {
      await this.producer.connect();
      this.connected = true;
    }
  }

  async publish(messages: OutgoingMessage[]) {
    if (messages.length === 0) return;
    await this.ensureProducer();
    const byTopic = new Map<string, OutgoingMessage[]>();
    for (const m of messages) {
      if (!byTopic.has(m.topic)) byTopic.set(m.topic, []);
      byTopic.get(m.topic)!.push(m);
    }
    await this.producer.sendBatch({
      acks: -1,
      topicMessages: [...byTopic.entries()].map(([topic, ms]) => ({
        topic,
        messages: ms.map((m) => ({
          key: m.key,
          value: JSON.stringify(m.value),
          headers: { "event-type": m.value.type, "event-id": m.value.id },
        })),
      })),
    });
  }

  async subscribe(topic: string, group: string, handler: Handler) {
    await this.ensureTopics(Object.values(TOPICS));
    const consumer = this.kafka.consumer({ groupId: group });
    consumer.on(consumer.events.CRASH, ({ payload }) => {
      this.log.error({ err: payload.error, topic, group, willRestart: payload.restart }, "consumer crashed");
      if (!payload.restart) this.crashed = true;
    });
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: true });
    this.consumers.push(consumer);
    await consumer.run({
      autoCommit: true, // kafkajs commits only offsets of messages whose handler resolved
      eachMessage: async ({ message, partition, heartbeat }) => {
        const event = parseEnvelope(message.value);
        if (!event) {
          this.log.error({ topic, partition, offset: message.offset }, "unreadable message; sending to DLQ");
          await this.ensureProducer();
          await this.producer.send({
            acks: -1,
            topic: `${topic}.dlq`,
            messages: [{ key: message.key, value: message.value }],
          });
          return;
        }
        for (let attempt = 1; ; attempt++) {
          try {
            await handler(event);
            return;
          } catch (err) {
            if (isTransient(err)) {
              if (this.closing) throw err; // offset not committed: redelivered after restart
              this.log.warn({ err, topic, eventId: event.id }, "database unavailable; will retry");
              await new Promise((r) => setTimeout(r, 1000));
              await heartbeat(); // stay in the consumer group while waiting
              attempt = 0;
              continue;
            }
            if (attempt >= MAX_ATTEMPTS) {
              this.log.error({ err, topic, partition, eventId: event.id }, "handler failed; sending to DLQ");
              await this.publish([{ topic: `${topic}.dlq`, key: message.key?.toString() ?? "", value: event }]);
              return;
            }
            await new Promise((r) => setTimeout(r, 50 * 2 ** attempt));
          }
        }
      },
    });
  }

  healthy() {
    return !this.crashed;
  }

  async close() {
    this.closing = true;
    await Promise.all(this.consumers.map((c) => c.disconnect()));
    if (this.connected) await this.producer.disconnect();
  }
}

/** Returns null if the message isn't JSON with an event id and data. */
export function parseEnvelope(value: Buffer | null): EventEnvelope | null {
  try {
    const event = JSON.parse(value?.toString() ?? "") as Partial<EventEnvelope> | null;
    const ok = typeof event?.id === "string" && typeof event.data === "object" && event.data !== null;
    return ok ? (event as EventEnvelope) : null;
  } catch {
    return null;
  }
}
