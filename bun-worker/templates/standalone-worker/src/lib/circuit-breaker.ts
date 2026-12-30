import CircuitBreaker from "opossum";
import { log } from "./logger";

export interface CircuitBreakerConfig {
  /** Per-call timeout enforced by the breaker (must be <= job timeout). */
  timeoutMs: number;
  /** How long the circuit stays open before a half-open trial call. */
  resetTimeoutMs: number;
  /** Failure percentage in the rolling window that opens the circuit. */
  errorThresholdPercentage: number;
  /** Minimum requests in the window before the breaker evaluates failures. */
  volumeThreshold: number;
  /** Stats rolling window length. */
  rollingCountTimeoutMs: number;
}

export const defaultCircuitBreakerConfig: CircuitBreakerConfig = {
  timeoutMs: 10_000,
  resetTimeoutMs: 30_000,
  errorThresholdPercentage: 50,
  volumeThreshold: 5,
  rollingCountTimeoutMs: 60_000,
};

/**
 * Create the ONE breaker for a downstream dependency. Create at bootstrap,
 * inject into handlers, share across concurrency — never per message.
 * Event listeners are wired to structured logs; expose `breaker.stats`
 * next to /metrics for downstream-health alerting.
 */
export function createCircuitBreaker<TArgs extends unknown[], TR>(
  name: string,
  action: (...args: TArgs) => Promise<TR>,
  cfg: CircuitBreakerConfig = defaultCircuitBreakerConfig,
): CircuitBreaker<TArgs, TR> {
  const breaker = new CircuitBreaker(action, {
    name,
    timeout: cfg.timeoutMs,
    resetTimeout: cfg.resetTimeoutMs,
    errorThresholdPercentage: cfg.errorThresholdPercentage,
    volumeThreshold: cfg.volumeThreshold,
    rollingCountTimeout: cfg.rollingCountTimeoutMs,
    rollingCountBuckets: 10,
    cache: false, // identical args must still execute — never skip real sends/writes
  });
  const bLog = log.child({ breaker: name });
  breaker.on("open", () => bLog.warn("circuit opened"));
  breaker.on("close", () => bLog.info("circuit closed"));
  breaker.on("halfOpen", () => bLog.info("circuit half-open, trialing"));
  breaker.on("timeout", (err: Error) => bLog.warn("circuit call timeout", { error: err.message }));
  breaker.on("reject", (err: Error) => bLog.warn("circuit call rejected fast", { error: err.message }));
  return breaker;
}

/** True for errors Opossum generated itself (open circuit, breaker timeout). */
export function isBreakerRejection(err: unknown): err is Error {
  return err instanceof Error && CircuitBreaker.isOurError(err);
}
