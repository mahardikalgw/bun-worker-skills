import type CircuitBreaker from "opossum";
import { PermanentError, RetryableError } from "../lib/errors";
import {
  createCircuitBreaker,
  isBreakerRejection,
  type CircuitBreakerConfig,
} from "../lib/circuit-breaker";
import type { JobContext, JobHandler } from "./registry";

// In-process guard: mailer errors are Errors, optionally carrying HTTP status.
function errorStatus(err: unknown): number | undefined {
  if (err instanceof Error && "status" in err && typeof err.status === "number") return err.status;
  return undefined;
}

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

/** Replace with the provider the user chose (SES/Resend/SMTP/FCM/…). */
export interface Mailer {
  send(msg: { recipient: string; subject: string; text?: string; html?: string }): Promise<{ providerId: string }>;
}

export interface EmailJobPayload {
  recipient: string;
  subject: string;
  text?: string;
  html?: string;
}

function validate(payload: unknown): EmailJobPayload {
  if (typeof payload !== "object" || payload === null) {
    throw new PermanentError("payload must be an object");
  }
  const p = payload as Record<string, unknown>;
  if (typeof p.recipient !== "string" || !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(p.recipient)) {
    throw new PermanentError("payload.recipient must be a valid email address");
  }
  if (typeof p.subject !== "string" || !p.subject.trim()) {
    throw new PermanentError("payload.subject is required");
  }
  if (typeof p.text !== "string" && typeof p.html !== "string") {
    throw new PermanentError("payload.text or payload.html is required");
  }
  return {
    recipient: p.recipient,
    subject: p.subject,
    text: typeof p.text === "string" ? p.text : undefined,
    html: typeof p.html === "string" ? p.html : undefined,
  };
}

export function makeEmailHandler(
  mailer: Mailer,
  options: {
    /** Pre-built breaker for this mailer (created once at bootstrap). */
    breaker?: CircuitBreaker<[EmailJobPayload], { providerId: string }>;
    breakerConfig?: CircuitBreakerConfig;
  } = {},
): JobHandler {
  const sendBreaker =
    options.breaker ??
    createCircuitBreaker("mailer", (msg: EmailJobPayload) => mailer.send(msg), options.breakerConfig);
  const resetMs = options.breakerConfig?.resetTimeoutMs ?? 30_000;
  return async (raw, ctx: JobContext) => {
    const payload = validate(raw);
    let result: { providerId: string };
    try {
      result = await sendBreaker.fire(payload);
    } catch (err) {
      if (isBreakerRejection(err)) {
        // Open circuit / breaker timeout: fail fast as retryable so the runner
        // nacks with backoff instead of burning attempts on a down provider.
        // Never DLQ on breaker rejection.
        throw new RetryableError(`circuit breaker rejected mailer call: ${err.message}`, resetMs);
      }
      const status = errorStatus(err);
      if (status !== undefined && status >= 400 && status < 500 && status !== 429) {
        throw new PermanentError(`mailer rejected message (${status}): ${errorMessage(err)}`);
      }
      throw new RetryableError(`mailer unavailable: ${errorMessage(err)}`);
    }
    ctx.log.info("email sent", { providerId: result.providerId, recipientDomain: payload.recipient.split("@")[1] });
  };
}
