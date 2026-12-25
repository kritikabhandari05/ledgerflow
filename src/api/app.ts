import Fastify, { type FastifyInstance, type FastifyReply, type FastifyRequest } from "fastify";
import jwt from "@fastify/jwt";
import rateLimit from "@fastify/rate-limit";
import { z, ZodError } from "zod";
import type { Config } from "../config.js";
import type { Db } from "../db/db.js";
import { AppError, forbidden, notFound } from "../errors.js";
import {
  accountJson,
  createAccount,
  getOwnedAccount,
  listAccounts,
  statement,
} from "../ledger/accounts.js";
import { pendingOutbox } from "../ledger/outbox.js";
import { reconcile } from "../ledger/reconciliation.js";
import {
  deposit,
  getTransfer,
  listRefunds,
  listTransfers,
  refundTransfer,
  requestHash,
  requestTransfer,
  transferJson,
  withIdempotency,
  type HttpResult,
} from "../ledger/transfers.js";
import { metrics, registry } from "../metrics.js";
import { isCurrency, parseAmount, SUPPORTED_CURRENCIES } from "../money.js";

export interface User {
  sub: string; // owner id
  role: "user" | "admin";
}

declare module "@fastify/jwt" {
  interface FastifyJWT {
    payload: User;
    user: User;
  }
}

const currency = z.string().refine(isCurrency, { message: `currency must be one of ${SUPPORTED_CURRENCIES.join(", ")}` });
const uuid = z.string().uuid();

const createAccountBody = z.object({ currency });
const depositBody = z.object({ amount: z.union([z.string(), z.number()]), currency });
const transferBody = z.object({
  fromAccountId: uuid,
  toAccountId: uuid,
  amount: z.union([z.string(), z.number()]),
  currency,
  reference: z.string().max(140).optional(),
});
const refundBody = z.object({
  amount: z.union([z.string(), z.number()]).optional(),
  reason: z.string().max(140).optional(),
});

function send(reply: FastifyReply, r: HttpResult) {
  if (r.replayed) reply.header("Idempotent-Replayed", "true");
  return reply.code(r.status).send(r.body);
}

const idemKey = (req: FastifyRequest) => req.headers["idempotency-key"] as string | undefined;

export async function buildApp(db: Db, cfg: Config): Promise<FastifyInstance> {
  const app = Fastify({
    logger: cfg.NODE_ENV === "test" ? false : { level: cfg.LOG_LEVEL },
    genReqId: () => crypto.randomUUID(),
  });

  await app.register(jwt, { secret: cfg.JWT_SECRET, sign: { expiresIn: "1h" } });
  await app.register(rateLimit, {
    max: cfg.RATE_LIMIT_PER_MINUTE,
    timeWindow: "1 minute",
    // The token is verified, not just decoded: otherwise anyone could forge a
    // token naming another user and use up that user's quota.
    // Per user when authenticated, per IP otherwise. Swap in a Redis store
    // (`redis` option) to share limits across API replicas.
    keyGenerator: (req) => {
      try {
        const token = req.headers.authorization?.split(" ")[1];
        if (token) return `u:${app.jwt.verify<User>(token).sub}`;
      } catch {
        /* invalid token: limit by IP */
      }
      return `ip:${req.ip}`;
    },
    allowList: (req) => req.url === "/metrics" || req.url.startsWith("/health"),
  });

  app.addHook("onResponse", async (req, reply) => {
    metrics.httpDuration.observe(
      { method: req.method, route: req.routeOptions.url ?? "unknown", status: String(reply.statusCode) },
      reply.elapsedTime / 1000,
    );
  });

  app.setErrorHandler((err, req, reply) => {
    if (err instanceof AppError) return reply.code(err.status).send({ error: err.code, message: err.message });
    if (err instanceof ZodError) {
      return reply.code(400).send({ error: "validation_error", message: err.issues.map((i) => `${i.path.join(".")}: ${i.message}`).join("; ") });
    }
    const e = err as { statusCode?: number; message?: string };
    if (e.statusCode && e.statusCode < 500) return reply.code(e.statusCode).send({ error: "request_error", message: e.message });
    req.log.error({ err }, "unhandled error");
    return reply.code(500).send({ error: "internal_error", message: "internal error" });
  });

  const auth = async (req: FastifyRequest) => {
    try {
      await req.jwtVerify();
    } catch {
      throw new AppError(401, "unauthorized", "missing or invalid bearer token");
    }
  };
  const admin = async (req: FastifyRequest) => {
    await auth(req);
    if (req.user.role !== "admin") throw forbidden("admin only");
  };

  // ------------------------------------------------------------ ops
  app.get("/healthz", async () => ({ ok: true }));
  app.get("/readyz", async () => {
    await db.query("SELECT 1");
    return { ok: true };
  });
  app.get("/metrics", async (_req, reply) => {
    metrics.outboxPending.set(await pendingOutbox(db));
    reply.header("Content-Type", registry.contentType);
    return registry.metrics();
  });

  // ------------------------------------------------------------ auth (demo)
  if (cfg.ENABLE_DEV_TOKENS) {
    // Stand-in for a real identity provider. Disabled when ENABLE_DEV_TOKENS=false.
    app.post("/v1/dev/token", async (req) => {
      const body = z.object({ userId: z.string().min(1).max(64), role: z.enum(["user", "admin"]).default("user") }).parse(req.body);
      return { token: app.jwt.sign({ sub: body.userId, role: body.role }) };
    });
  }

  // ------------------------------------------------------------ accounts
  app.post("/v1/accounts", { preHandler: auth }, async (req, reply) => {
    const body = createAccountBody.parse(req.body);
    const acc = await createAccount(db, req.user.sub, body.currency);
    return reply.code(201).send(accountJson(acc));
  });

  app.get("/v1/accounts", { preHandler: auth }, async (req) => ({
    items: (await listAccounts(db, req.user.sub)).map(accountJson),
  }));

  app.get<{ Params: { id: string } }>("/v1/accounts/:id", { preHandler: auth }, async (req) => {
    const id = uuid.parse(req.params.id);
    return accountJson(await getOwnedAccount(db, id, req.user.sub));
  });

  app.get<{ Params: { id: string }; Querystring: { limit?: string; before?: string } }>(
    "/v1/accounts/:id/statement",
    { preHandler: auth },
    async (req) => {
      const id = uuid.parse(req.params.id);
      await getOwnedAccount(db, id, req.user.sub);
      const limit = Math.min(Math.max(Number(req.query.limit ?? 50) || 50, 1), 200);
      const before = req.query.before && /^\d+$/.test(req.query.before) ? req.query.before : undefined;
      return statement(db, id, limit, before);
    },
  );

  app.post<{ Params: { id: string } }>("/v1/accounts/:id/deposits", { preHandler: auth }, async (req, reply) => {
    const id = uuid.parse(req.params.id);
    const body = depositBody.parse(req.body);
    const amount = parseAmount(body.amount);
    const result = await withIdempotency(db, req.user.sub, idemKey(req), requestHash(`deposit:${id}`, body), (q) =>
      deposit(q, req.user.sub, id, amount, body.currency),
    );
    return send(reply, result);
  });

  // ------------------------------------------------------------ transfers
  app.post("/v1/transfers", { preHandler: auth }, async (req, reply) => {
    const body = transferBody.parse(req.body);
    const amount = parseAmount(body.amount);
    const result = await withIdempotency(db, req.user.sub, idemKey(req), requestHash("transfer", body), (q) =>
      requestTransfer(q, req.user.sub, { ...body, amount }),
    );
    return send(reply, result);
  });

  app.get<{ Params: { id: string } }>("/v1/transfers/:id", { preHandler: auth }, async (req) => {
    const t = await getTransfer(db, uuid.parse(req.params.id));
    if (!t || t.ownerId !== req.user.sub) throw notFound("transfer"); // don't leak existence
    return transferJson(t);
  });

  app.get<{ Querystring: { limit?: string } }>("/v1/transfers", { preHandler: auth }, async (req) => {
    const limit = Math.min(Math.max(Number(req.query.limit ?? 50) || 50, 1), 200);
    return { items: (await listTransfers(db, req.user.sub, limit)).map(transferJson) };
  });

  app.post<{ Params: { id: string } }>("/v1/transfers/:id/refunds", { preHandler: auth }, async (req, reply) => {
    const id = uuid.parse(req.params.id);
    const body = refundBody.parse(req.body ?? {});
    const amount = body.amount === undefined ? undefined : parseAmount(body.amount);
    const result = await withIdempotency(db, req.user.sub, idemKey(req), requestHash(`refund:${id}`, body), (q) =>
      refundTransfer(q, req.user.sub, id, amount, body.reason),
    );
    return send(reply, result);
  });

  app.get<{ Params: { id: string } }>("/v1/transfers/:id/refunds", { preHandler: auth }, async (req) =>
    listRefunds(db, req.user.sub, uuid.parse(req.params.id)),
  );

  // ------------------------------------------------------------ admin
  app.get("/v1/admin/reconciliation", { preHandler: admin }, async () => reconcile(db));

  return app;
}
