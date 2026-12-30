export type QueueDriver = "memory" | "tencent-cmq" | "cloudflare";
import type { CircuitBreakerConfig } from "./lib/circuit-breaker";

export interface Config {
  queueDriver: QueueDriver;
  port: number;
  concurrency: number;
  jobTimeoutMs: number;
  maxAttempts: number;
  backoffBaseMs: number;
  backoffCapMs: number;
  idempotencyDriver: "memory" | "sqlite";
  idempotencyDbPath: string;
  idempotencyTtlMs: number;
  cmq: { queueName: string; dlqName: string; endpoint: string; region: string; secretId: string; secretKey: string };
  cloudflare: { forwarderUrl: string; ingestToken: string };
  circuitBreaker: CircuitBreakerConfig;
  drainMs: number;
}

function num(name: string, fallback: number): number {
  const raw = Bun.env[name];
  if (raw === undefined || raw === "") return fallback;
  const n = Number(raw);
  if (!Number.isFinite(n) || n <= 0) throw new Error(`Invalid ${name}: expected positive number, got "${raw}"`);
  return n;
}

function requiredIf(name: string, condition: boolean): string {
  const v = Bun.env[name] ?? "";
  if (condition && !v) throw new Error(`Missing required env var: ${name}`);
  return v;
}

export function loadConfig(): Config {
  const driver = (Bun.env.QUEUE_DRIVER ?? "memory") as QueueDriver;
  if (!["memory", "tencent-cmq", "cloudflare"].includes(driver)) {
    throw new Error(`Invalid QUEUE_DRIVER: "${driver}" (expected memory | tencent-cmq | cloudflare)`);
  }
  const isCmq = driver === "tencent-cmq";
  const isCf = driver === "cloudflare";
  return {
    queueDriver: driver,
    port: num("PORT", 8080),
    concurrency: num("CONCURRENCY", 5),
    jobTimeoutMs: num("JOB_TIMEOUT_MS", 60_000),
    maxAttempts: num("MAX_ATTEMPTS", 5),
    backoffBaseMs: num("BACKOFF_BASE_MS", 1_000),
    backoffCapMs: num("BACKOFF_CAP_MS", 300_000),
    idempotencyDriver: (Bun.env.IDEMPOTENCY_DRIVER as "memory" | "sqlite") ?? "memory",
    idempotencyDbPath: Bun.env.IDEMPOTENCY_DB_PATH ?? "./worker-state.sqlite",
    idempotencyTtlMs: num("IDEMPOTENCY_TTL_MS", 3_600_000),
    cmq: {
      queueName: requiredIf("CMQ_QUEUE_NAME", isCmq),
      dlqName: Bun.env.CMQ_DLQ_NAME ?? "",
      endpoint: Bun.env.CMQ_ENDPOINT ?? "https://cmq.ap-singapore.qcloud.com",
      region: Bun.env.TENCENT_REGION ?? "ap-singapore",
      secretId: requiredIf("TENCENT_SECRET_ID", isCmq),
      secretKey: requiredIf("TENCENT_SECRET_KEY", isCmq),
    },
    cloudflare: {
      forwarderUrl: requiredIf("CLOUDFLARE_FORWARDER_URL", isCf),
      ingestToken: requiredIf("INGEST_TOKEN", isCf),
    },
    drainMs: num("DRAIN_MS", 30_000),
    circuitBreaker: {
      timeoutMs: num("CIRCUIT_TIMEOUT_MS", 10_000),
      resetTimeoutMs: num("CIRCUIT_RESET_TIMEOUT_MS", 30_000),
      errorThresholdPercentage: num("CIRCUIT_ERROR_THRESHOLD_PERCENTAGE", 50),
      volumeThreshold: num("CIRCUIT_VOLUME_THRESHOLD", 5),
      rollingCountTimeoutMs: num("CIRCUIT_ROLLING_COUNT_TIMEOUT_MS", 60_000),
    },
  };
}

/** Full-jitter exponential backoff, capped. */
export function backoffMs(attempt: number, base: number, cap: number, rng: () => number = Math.random): number {
  const ceiling = Math.min(cap, base * 2 ** attempt);
  return Math.floor(rng() * ceiling);
}
