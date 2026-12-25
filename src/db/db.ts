import pg from "pg";
import type { PGlite } from "@electric-sql/pglite";

/** Anything that can run a parameterised query: a pool, a client inside a transaction, etc. */
export interface Queryable {
  query<T = Record<string, unknown>>(sql: string, params?: unknown[]): Promise<{ rows: T[] }>;
}

export interface Db extends Queryable {
  /** Runs fn inside a single transaction. Retries on serialization failures/deadlocks. */
  tx<T>(fn: (q: Queryable) => Promise<T>): Promise<T>;
  /** Runs a multi-statement SQL script (migrations). */
  exec(sql: string): Promise<void>;
  close(): Promise<void>;
  readonly kind: "postgres" | "pglite";
}

const RETRYABLE = new Set(["40001", "40P01"]); // serialization_failure, deadlock_detected

/** Production adapter: node-postgres connection pool. */
export class PgDb implements Db {
  readonly kind = "postgres" as const;
  private pool: pg.Pool;

  constructor(url: string, max = 20, onError: (err: Error) => void = () => {}) {
    this.pool = new pg.Pool({ connectionString: url, max });
    // When Postgres restarts, open connections emit "error". Node exits on an
    // "error" event nobody listens to, so without these the whole service would
    // die. The pool drops broken connections and opens new ones by itself.
    this.pool.on("error", onError);
    this.pool.on("connect", (client) => client.on("error", onError));
  }

  async query<T>(sql: string, params: unknown[] = []) {
    const r = await this.pool.query(sql, params);
    return { rows: r.rows as T[] };
  }

  async tx<T>(fn: (q: Queryable) => Promise<T>): Promise<T> {
    for (let attempt = 1; ; attempt++) {
      const client = await this.pool.connect();
      try {
        await client.query("BEGIN");
        const q: Queryable = {
          query: async <R>(sql: string, params: unknown[] = []) => {
            const r = await client.query(sql, params);
            return { rows: r.rows as R[] };
          },
        };
        const out = await fn(q);
        await client.query("COMMIT");
        return out;
      } catch (err) {
        await client.query("ROLLBACK").catch(() => {});
        const code = (err as { code?: string }).code;
        if (code && RETRYABLE.has(code) && attempt < 4) {
          await new Promise((r) => setTimeout(r, 10 * attempt + Math.random() * 20));
          continue;
        }
        throw err;
      } finally {
        client.release();
      }
    }
  }

  async exec(sql: string) {
    await this.pool.query(sql);
  }

  async close() {
    await this.pool.end();
  }
}

/** Dev/test adapter: real Postgres compiled to WebAssembly, running in-process. */
export class PgliteDb implements Db {
  readonly kind = "pglite" as const;
  constructor(private db: PGlite) {}

  static async create(dataDir?: string): Promise<PgliteDb> {
    const { PGlite } = await import("@electric-sql/pglite");
    if (dataDir) {
      const { mkdirSync } = await import("node:fs");
      mkdirSync(dataDir, { recursive: true });
    }
    const db = dataDir ? new PGlite(dataDir) : new PGlite();
    await db.waitReady;
    return new PgliteDb(db);
  }

  async query<T>(sql: string, params: unknown[] = []) {
    const r = await this.db.query<T>(sql, params);
    return { rows: r.rows };
  }

  async tx<T>(fn: (q: Queryable) => Promise<T>): Promise<T> {
    return this.db.transaction(async (t) =>
      fn({
        query: async <R>(sql: string, params: unknown[] = []) => {
          const r = await t.query<R>(sql, params);
          return { rows: r.rows };
        },
      }),
    );
  }

  async exec(sql: string) {
    await this.db.exec(sql);
  }

  async close() {
    await this.db.close();
  }
}

export async function connect(databaseUrl: string, pgliteDir?: string, onError?: (err: Error) => void): Promise<Db> {
  if (databaseUrl) return new PgDb(databaseUrl, undefined, onError);
  return PgliteDb.create(pgliteDir);
}
