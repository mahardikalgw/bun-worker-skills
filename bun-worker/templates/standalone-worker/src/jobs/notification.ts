import { PermanentError, RetryableError } from "../lib/errors";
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

export function makeEmailHandler(mailer: Mailer): JobHandler {
  return async (raw, ctx: JobContext) => {
    const payload = validate(raw);
    let result: { providerId: string };
    try {
      result = await mailer.send(payload);
    } catch (err) {
      const status = errorStatus(err);
      if (status !== undefined && status >= 400 && status < 500 && status !== 429) {
        throw new PermanentError(`mailer rejected message (${status}): ${errorMessage(err)}`);
      }
      throw new RetryableError(`mailer unavailable: ${errorMessage(err)}`);
    }
    ctx.log.info("email sent", { providerId: result.providerId, recipientDomain: payload.recipient.split("@")[1] });
  };
}
