import type { Logger } from "pino";
import type { EventEnvelope } from "./types.js";

export type Handler = (event: EventEnvelope) => Promise<void>;

export interface OutgoingMessage {
  topic: string;
  key: string;
  value: EventEnvelope;
}

/**
 * Minimal message-bus abstraction. KafkaBus is used in production;
 * InMemoryBus lets the whole system run (and be tested) without Kafka.
 * Both give at-least-once delivery, so every consumer must be idempotent.
 */
export interface EventBus {
  publish(messages: OutgoingMessage[]): Promise<void>;
  subscribe(topic: string, group: string, handler: Handler): Promise<void>;
  /** False once a consumer has stopped for good, so health checks can trigger a restart. */
  healthy(): boolean;
  close(): Promise<void>;
}

export const MAX_ATTEMPTS = 5;

/**
 * In-process bus with consumer-group semantics: every group receives every
 * message once, messages with the same key are delivered in order, failed
 * handlers are retried with backoff and finally routed to `<topic>.dlq`.
 */
export class InMemoryBus implements EventBus {
  private groups = new Map<string, Map<string, Handler>>(); // topic -> group -> handler
  private queues = new Map<string, OutgoingMessage[]>(); // `${topic}|${group}` -> pending
  private running = new Set<string>();
  private inflight = 0;
  private idleWaiters: (() => void)[] = [];
  readonly deadLetters: OutgoingMessage[] = [];
  readonly published: OutgoingMessage[] = [];

  constructor(
    private log?: Logger,
    private retryDelayMs = 5,
  ) {}

  async publish(messages: OutgoingMessage[]) {
    for (const m of messages) {
      this.published.push(m);
      const groups = this.groups.get(m.topic);
      if (!groups) continue;
      for (const group of groups.keys()) {
        const q = `${m.topic}|${group}`;
        if (!this.queues.has(q)) this.queues.set(q, []);
        this.queues.get(q)!.push(m);
        this.pump(m.topic, group);
      }
    }
  }

  async subscribe(topic: string, group: string, handler: Handler) {
    if (!this.groups.has(topic)) this.groups.set(topic, new Map());
    this.groups.get(topic)!.set(group, handler);
  }

  /** Delivers queued messages for one (topic, group) sequentially. */
  private pump(topic: string, group: string) {
    const q = `${topic}|${group}`;
    if (this.running.has(q)) return;
    this.running.add(q);
    this.inflight++;
    setImmediate(async () => {
      const queue = this.queues.get(q)!;
      const handler = this.groups.get(topic)!.get(group)!;
      while (queue.length > 0) {
        const msg = queue.shift()!;
        for (let attempt = 1; ; attempt++) {
          try {
            await handler(msg.value);
            break;
          } catch (err) {
            if (attempt >= MAX_ATTEMPTS) {
              this.log?.error({ err, topic, group, eventId: msg.value.id }, "handler failed; sent to DLQ");
              this.deadLetters.push({ ...msg, topic: `${topic}.dlq` });
              break;
            }
            await new Promise((r) => setTimeout(r, this.retryDelayMs * 2 ** attempt));
          }
        }
      }
      this.running.delete(q);
      this.inflight--;
      if (this.inflight === 0) this.idleWaiters.splice(0).forEach((r) => r());
    });
  }

  /** Resolves when no deliveries are in progress (tests use this). */
  idle(): Promise<void> {
    if (this.inflight === 0) return Promise.resolve();
    return new Promise((r) => this.idleWaiters.push(r));
  }

  healthy() {
    return true;
  }

  async close() {}
}
