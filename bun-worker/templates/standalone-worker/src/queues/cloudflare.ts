import type { Config } from "../config";
import { log } from "../lib/logger";
import type { IncomingMessage, JobEnvelope, MessageHandler, QueuePort } from "./port";
import type { Runner } from "../lib/runner";

/**
 * Cloudflare Queues adapter. Bun cannot poll Cloudflare Queues — the thin
 * forwarder Worker (cloudflare-forwarder/) POSTs batches to /ingest, and
 * Bun produces by POSTing to the forwarder's /enqueue. See the skill's
 * references/queue-adapters.md.
 */
export class CloudflareQueue implements QueuePort {
  private handler: MessageHandler | null = null;

  constructor(
    private config: Config,
    private runner: Runner,
  ) {}

  stop(): void {}
  async close(): Promise<void> {}

  async startConsumer(handler: MessageHandler): Promise<void> {
    this.handler = handler;
    // Push-based: nothing to poll. HTTP server (http.ts) drives handleIngest.
    void this.handler;
  }

  async send<T>(envelope: JobEnvelope<T>): Promise<void> {
    const res = await fetch(`${this.config.cloudflare.forwarderUrl}/enqueue`, {
      method: "POST",
      headers: {
        authorization: `Bearer ${this.config.cloudflare.ingestToken}`,
        "content-type": "application/json",
      },
      body: JSON.stringify(envelope),
    });
    if (!res.ok) throw new Error(`cloudflare forwarder /enqueue failed: ${res.status}`);
  }

  async sendToDlq<T>(envelope: JobEnvelope<T>, reason: string): Promise<void> {
    await this.send({ ...envelope, type: "dlq", payload: { original: envelope, reason } });
  }

  /**
   * Batch semantics (default in forwarder): all-acked only when every
   * message acked/DLQed. A retry outcome fails the batch → forwarder
   * retry()s all → runner idempotency makes reprocessing safe.
   */
  async handleIngest(batch: JobEnvelope[]): Promise<{ acked: string[]; retry: string[] }> {
    const acked: string[] = [];
    const retry: string[] = [];
    const outcomes = await Promise.all(
      batch.map(async (envelope) => {
        let outcome: "acked" | "retry" | "dlq" = "retry";
        const msg: IncomingMessage = {
          envelope,
          ack: async () => { outcome = "acked"; },
          nack: async () => { outcome = "retry"; },
          toDlq: async (reason: string) => {
            await this.sendToDlq(envelope, reason);
            outcome = "dlq";
          },
        };
        const result = await this.runner.handle(msg);
        return { id: envelope.id, result };
      }),
    );
    for (const o of outcomes) {
      if (o.result === "retry") retry.push(o.id);
      else acked.push(o.id);
    }
    if (retry.length > 0) {
      log.warn("ingest batch has retries; forwarder will retry whole batch", { retryCount: retry.length });
    }
    return { acked, retry };
  }
}
