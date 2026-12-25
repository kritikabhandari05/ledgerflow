/** An error that maps directly to an HTTP response. */
export class AppError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: string,
    message: string,
  ) {
    super(message);
  }
}

const TRANSIENT_CODES = new Set([
  "ECONNREFUSED", "ECONNRESET", "EPIPE", "ETIMEDOUT", "ENOTFOUND", "EAI_AGAIN", "EHOSTUNREACH", // network
  "57P01", "57P02", "57P03", "53300", // Postgres shutting down, starting up, or out of connections
]);

/** True if the database is unreachable right now, i.e. the message being handled is not at fault. */
export function isTransient(err: unknown): boolean {
  const e = err as { code?: string; message?: string } | null;
  if (e?.code && (TRANSIENT_CODES.has(e.code) || e.code.startsWith("08"))) return true;
  return /connection terminated|client has encountered a connection error/i.test(e?.message ?? "");
}

export const notFound = (what: string) => new AppError(404, "not_found", `${what} not found`);
export const forbidden = (msg = "forbidden") => new AppError(403, "forbidden", msg);
export const badRequest = (msg: string) => new AppError(400, "bad_request", msg);
export const conflict = (code: string, msg: string) => new AppError(409, code, msg);
export const unprocessable = (code: string, msg: string) => new AppError(422, code, msg);
