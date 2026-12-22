import client from "prom-client";

export const registry = new client.Registry();
client.collectDefaultMetrics({ register: registry });

export const metrics = {
  httpDuration: new client.Histogram({
    name: "http_request_duration_seconds",
    help: "HTTP request latency",
    labelNames: ["method", "route", "status"],
    buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5],
    registers: [registry],
  }),
  transfers: new client.Counter({
    name: "ledger_transfers_total",
    help: "Transfers by final status",
    labelNames: ["status"],
    registers: [registry],
  }),
  postDuration: new client.Histogram({
    name: "ledger_post_duration_seconds",
    help: "Time to post a transfer to the ledger (locks + entries + commit)",
    buckets: [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25],
    registers: [registry],
  }),
  eventsConsumed: new client.Counter({
    name: "events_consumed_total",
    help: "Events handled by consumers",
    labelNames: ["consumer", "outcome"], // processed | duplicate
    registers: [registry],
  }),
  outboxPublished: new client.Counter({
    name: "outbox_published_total",
    help: "Outbox rows published to the bus",
    registers: [registry],
  }),
  outboxPending: new client.Gauge({
    name: "outbox_pending",
    help: "Outbox rows not yet published (relay lag)",
    registers: [registry],
  }),
  riskDecisions: new client.Counter({
    name: "risk_decisions_total",
    help: "Risk engine decisions",
    labelNames: ["decision"],
    registers: [registry],
  }),
};
