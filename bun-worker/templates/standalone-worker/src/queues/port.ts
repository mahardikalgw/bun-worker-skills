export interface JobEnvelope<T = unknown> {
  id: string;
  idempotencyKey: string;
  type: string;
  payload: T;
  attempts: number;
  correlationId: string;
  enqueuedAt: string;
}

export interface IncomingMessage<T = unknown> {
  envelope: JobEnvelope<T>;
  ack(): Promise<void>;
  nack(opts?: { retryDelayMs?: number }): Promise<void>;
  toDlq(reason: string): Promise<void>;
}

export type MessageHandler = (msg: IncomingMessage) => Promise<void>;

export interface QueuePort {
  /** Poll-consume loop (memory/CMQ). Cloudflare: no-op — see handleIngest. */
  startConsumer(handler: MessageHandler): Promise<void>;
  send<T>(envelope: JobEnvelope<T>): Promise<void>;
  sendToDlq<T>(envelope: JobEnvelope<T>, reason: string): Promise<void>;
  /** Push-consume entry (Cloudflare forwarder). Optional per adapter. */
  handleIngest?(batch: JobEnvelope[]): Promise<{ acked: string[]; retry: string[] }>;
  stop(): void;
  close(): Promise<void>;
}

export function newEnvelope<T>(partial: {
  id?: string;
  idempotencyKey: string;
  type: string;
  payload: T;
  correlationId?: string;
}): JobEnvelope<T> {
  return {
    id: partial.id ?? crypto.randomUUID(),
    idempotencyKey: partial.idempotencyKey,
    type: partial.type,
    payload: partial.payload,
    attempts: 0,
    correlationId: partial.correlationId ?? crypto.randomUUID(),
    enqueuedAt: new Date().toISOString(),
  };
}
