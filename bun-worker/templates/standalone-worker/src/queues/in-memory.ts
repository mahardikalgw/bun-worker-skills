import type { IncomingMessage, JobEnvelope, MessageHandler, QueuePort } from "./port";

/** Dev/test adapter. No durability — never QUEUE_DRIVER=memory in production. */
export class InMemoryQueue implements QueuePort {
  private items: Array<{ envelope: JobEnvelope; availableAt: number }> = [];
  readonly dlq: Array<{ envelope: JobEnvelope; reason: string }> = [];
  private running = false;

  async send<T>(envelope: JobEnvelope<T>): Promise<void> {
    this.items.push({ envelope: envelope as JobEnvelope, availableAt: Date.now() });
  }

  async sendToDlq<T>(envelope: JobEnvelope<T>, reason: string): Promise<void> {
    this.dlq.push({ envelope: envelope as JobEnvelope, reason });
  }

  stop(): void { this.running = false; }
  async close(): Promise<void> { this.stop(); }

  depth(): number { return this.items.length; }

  async startConsumer(handler: MessageHandler): Promise<void> {
    this.running = true;
    while (this.running) {
      const now = Date.now();
      const idx = this.items.findIndex((i) => i.availableAt <= now);
      if (idx === -1) {
        await Bun.sleep(25);
        continue;
      }
      const [item] = this.items.splice(idx, 1);
      const msg: IncomingMessage = this.wrapMessage(item!.envelope);
      // Runner bounds concurrency; do not await completion here.
      void handler(msg);
    }
  }

  private wrapMessage(envelope: JobEnvelope): IncomingMessage {
    return {
      envelope,
      ack: async () => {},
      nack: async ({ retryDelayMs } = {}) => {
        const next: JobEnvelope = { ...envelope, attempts: envelope.attempts + 1 };
        this.items.push({ envelope: next, availableAt: Date.now() + (retryDelayMs ?? 0) });
      },
      toDlq: async (reason: string) => {
        await this.sendToDlq(envelope, reason);
      },
    };
  }
}
