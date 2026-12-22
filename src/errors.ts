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

export const notFound = (what: string) => new AppError(404, "not_found", `${what} not found`);
export const forbidden = (msg = "forbidden") => new AppError(403, "forbidden", msg);
export const badRequest = (msg: string) => new AppError(400, "bad_request", msg);
export const conflict = (code: string, msg: string) => new AppError(409, code, msg);
export const unprocessable = (code: string, msg: string) => new AppError(422, code, msg);
