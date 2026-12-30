import { backoffMs, type Config } from "../config";
import { PermanentError, RetryableError } from "./errors";
import type { IdempotencyStore } from "./idempotency";
import type { HandlerRegistry } from "../jobs/registry";
import type { IncomingMessage } from "../queues/port";
import { log } from "./logger";

export interface Metrics {
  received: number;
  succeeded: number;
  failed: number;
  retried: number;
  dlq: number;
  duplicatesSkipped: number;
  inFlight: number;
}

export type Outcome = "acked" | "retry" | "dlq";

export class Runner {
  readonly metrics: Metrics = {
    received: 0, succeeded: 0, failed: 0, retried: 0, dlq: 0, duplicatesSkipped: 0, inFlight: 0,
  };
  private active = 0;
  private waiters: Array<() => void> = [];
  private inFlightJobs = new Set<Promise<unknown>>();

  constructor(
    private config: Config,
    private registry: HandlerRegistry,
    private store: IdempotencyStore,
  ) {}

  private async acquire(): Promise<void> {
    if (this.active < this.config.concurrency) {
      this.active++;
      return;
    }
    const { promise, resolve } = Promise.withResolvers<void>();
    this.waiters.push(resolve);
    await promise;
  }

  private release(): void {
    const next = this.waiters.shift();
    if (next) {
      next(); // waiter inherits this slot; active stays constant
    } else {
      this.active--;
    }
  }

  /** Bounded-concurrency processing; used by poll adapters and ingest. */
  async handle(msg: IncomingMessage): Promise<Outcome> {
    await this.acquire();
    try {
      return await this.handleInternal(msg);
    } finally {
      this.release();
    }
  }

  private async handleInternal(msg: IncomingMessage): Promise<Outcome> {
    const cfg = this.config;
    const env = msg.envelope;
    const jobLog = log.child({
      jobType: env.type, messageId: env.id, idempotencyKey: env.idempotencyKey,
      correlationId: env.correlationId, attempt: env.attempts,
    });
    this.metrics.received++;
    this.metrics.inFlight++;
    const started = Date.now();
    try {
      const claim = this.store.claim(env.idempotencyKey, cfg.idempotencyTtlMs);
      if (claim === "done") {
        this.metrics.duplicatesSkipped++;
        jobLog.info("duplicate skipped", { outcome: "skipped-duplicate" });
        await msg.ack();
        return "acked";
      }
      if (claim === "in-flight") {
        jobLog.warn("duplicate in-flight, will retry", { outcome: "retry" });
        await msg.nack({ retryDelayMs: 1_000 });
        this.metrics.retried++;
        return "retry";
      }

      const handler = this.registry.get(env.type);
      if (!handler) {
        // Unknown type is permanent — never crash-loop a poison message.
        this.store.complete(env.idempotencyKey);
        this.metrics.dlq++;
        jobLog.error("unknown job type -> dlq", { outcome: "dlq", reason: "unknown-type" });
        await msg.toDlq("unknown-type");
        return "dlq";
      }

      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), cfg.jobTimeoutMs);
      try {
        await handler(env.payload, {
          correlationId: env.correlationId, attempt: env.attempts,
          signal: controller.signal, log: jobLog,
        });
      } finally {
        clearTimeout(timer);
      }

      this.store.complete(env.idempotencyKey);
      await msg.ack();
      this.metrics.succeeded++;
      jobLog.info("job succeeded", { outcome: "success", durationMs: Date.now() - started });
      return "acked";
    } catch (err) {
      this.metrics.failed++;
      const isPermanent = err instanceof PermanentError;
      const exceeded = env.attempts + 1 >= cfg.maxAttempts;
      if (isPermanent || exceeded) {
        this.store.complete(env.idempotencyKey);
        const reason = isPermanent ? `permanent: ${messageOf(err)}` : "max-attempts-exceeded";
        this.metrics.dlq++;
        jobLog.error("job -> dlq", { outcome: "dlq", reason, durationMs: Date.now() - started });
        await msg.toDlq(reason);
        return "dlq";
      }
      // Retryable: release claim so redelivery can re-run, nack with backoff.
      this.store.release(env.idempotencyKey);
      const retryAfter = err instanceof RetryableError ? err.retryAfterMs : undefined;
      const delay = retryAfter !== undefined
        ? Math.min(cfg.backoffCapMs, retryAfter)
        : backoffMs(env.attempts, cfg.backoffBaseMs, cfg.backoffCapMs);
      this.metrics.retried++;
      jobLog.warn("job will retry", { outcome: "retry", retryDelayMs: delay, error: messageOf(err) });
      await msg.nack({ retryDelayMs: delay });
      return "retry";
    } finally {
      this.metrics.inFlight--;
    }
  }

  /** Track a job promise for graceful drain on shutdown. */
  track(p: Promise<unknown>): void {
    this.inFlightJobs.add(p);
    void p.finally(() => this.inFlightJobs.delete(p));
  }

  async drain(deadlineMs: number): Promise<void> {
    const deadline = Date.now() + deadlineMs;
    while (this.inFlightJobs.size > 0 && Date.now() < deadline) {
      await Promise.allSettled([...this.inFlightJobs]);
    }
  }
}

function messageOf(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}
