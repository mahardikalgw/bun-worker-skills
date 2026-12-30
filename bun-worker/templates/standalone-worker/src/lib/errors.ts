/** Downstream 5xx/timeout/rate-limit: safe to retry with backoff. */
export class RetryableError extends Error {
  constructor(message: string, public retryAfterMs?: number) {
    super(message);
    this.name = "RetryableError";
  }
}

/** Validation, unknown type, 4xx that will not heal: DLQ immediately. */
export class PermanentError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "PermanentError";
  }
}
