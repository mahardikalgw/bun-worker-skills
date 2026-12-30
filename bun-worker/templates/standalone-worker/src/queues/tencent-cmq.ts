import type { Config } from "../config";
import type { IncomingMessage, JobEnvelope, MessageHandler, QueuePort } from "./port";

/**
 * Tencent Cloud Message Queue (CMQ) adapter — implement before using
 * QUEUE_DRIVER=tencent-cmq. Full mapping in the bun-worker skill's
 * references/queue-adapters.md:
 *   consume  = ReceiveMessage long-poll (receipt handle + visibility timeout)
 *   ack      = DeleteMessage(receiptHandle)
 *   nack     = change visibility / leave to visibility expiry
 *   send     = SendMessage(JSON envelope) to CMQ_QUEUE_NAME
 *   sendToDlq= SendMessage to CMQ_DLQ_NAME (or rely on queue DLQ config)
 * All signing/SDK code stays in this file; credentials from config env.
 * Envelope fields (idempotencyKey/type/correlationId/attempts) travel in
 * the JSON body — provider metadata support varies.
 */
export class TencentCmqQueue implements QueuePort {
  constructor(private config: Config) {}

  stop(): void {}
  async close(): Promise<void> {}

  async startConsumer(_handler: MessageHandler): Promise<void> {
    throw new Error(
      "TencentCmqQueue.startConsumer not implemented: follow references/queue-adapters.md (long-poll ReceiveMessage)",
    );
  }

  async send<T>(_envelope: JobEnvelope<T>): Promise<void> {
    throw new Error("TencentCmqQueue.send not implemented: see references/queue-adapters.md");
  }

  async sendToDlq<T>(_envelope: JobEnvelope<T>, _reason: string): Promise<void> {
    throw new Error("TencentCmqQueue.sendToDlq not implemented: see references/queue-adapters.md");
  }
}
