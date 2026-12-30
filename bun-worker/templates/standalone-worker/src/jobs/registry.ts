import type { Logger } from "../lib/logger";

export interface JobContext {
  correlationId: string;
  attempt: number;
  signal: AbortSignal;
  log: Logger;
}

export type JobHandler<T = unknown> = (payload: T, ctx: JobContext) => Promise<void>;

export type HandlerRegistry = Map<string, JobHandler>;

export function createRegistry(): HandlerRegistry {
  return new Map();
}
