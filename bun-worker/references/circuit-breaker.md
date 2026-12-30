# Circuit breaker (Opossum) — required for every downstream call

Every external call a handler makes (mail/push provider, storage, source or
destination API) **must** go through a circuit breaker from
[Opossum](https://www.npmjs.com/package/opossum) (`opossum@^10`, types from
`@types/opossum`). Retry/backoff decides *when* a failed job comes back; the
breaker decides whether to call a struggling downstream at all. They are
complementary — a breaker never replaces idempotency, ack-after-success, or
the runner's retry/DLQ policy.

## Why

Without a breaker, a down provider turns into a thundering herd: every
redelivery and every concurrent job hammers it until the queue backs up and
attempts burn out into DLQ. With a breaker: failures open the circuit, calls
fail fast (no network, no timeout wait), the runner nacks with backoff, and
after `resetTimeout` a half-open trial call checks recovery. When the
provider heals, jobs flow again instead of sitting in DLQ.

## Setup (template: `src/lib/circuit-breaker.ts`)

One breaker **per downstream** (per provider/endpoint), created once at
bootstrap — never per message:

```ts
import CircuitBreaker from "opossum";
import { log } from "./logger";

export interface CircuitBreakerConfig {
  timeoutMs: number;                 // per-call timeout inside the breaker
  resetTimeoutMs: number;            // open -> half-open delay
  errorThresholdPercentage: number;  // failure % that opens the circuit
  volumeThreshold: number;           // min requests in window before evaluating
  rollingCountTimeoutMs: number;     // stats window
}

export const defaultCircuitBreakerConfig: CircuitBreakerConfig = {
  timeoutMs: 10_000,
  resetTimeoutMs: 30_000,
  errorThresholdPercentage: 50,
  volumeThreshold: 5,
  rollingCountTimeoutMs: 60_000,
};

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
    cache: false, // NEVER cache: identical args must still execute (sends!)
  });
  const bLog = log.child({ breaker: name });
  breaker.on("open", () => bLog.warn("circuit opened"));
  breaker.on("close", () => bLog.info("circuit closed"));
  breaker.on("halfOpen", () => bLog.info("circuit half-open, trialing"));
  breaker.on("timeout", (err) => bLog.warn("circuit call timeout", { error: err.message }));
  breaker.on("reject", (err) => bLog.warn("circuit call rejected fast", { error: err.message }));
  return breaker;
}

/** True for errors Opossum itself generated (open circuit, timeout, ...). */
export function isBreakerRejection(err: unknown): err is Error {
  return err instanceof Error && CircuitBreaker.isOurError(err);
}
```

Defaults are env-tunable in the template (`CIRCUIT_TIMEOUT_MS`,
`CIRCUIT_RESET_TIMEOUT_MS`, `CIRCUIT_ERROR_THRESHOLD_PERCENTAGE`,
`CIRCUIT_VOLUME_THRESHOLD`, `CIRCUIT_ROLLING_COUNT_TIMEOUT_MS` — see
`src/config.ts`). Tune per downstream, not globally, when a provider's
profile differs.

## Using it in a handler (notification example, from the template)

Wrap the downstream client, keep the existing error classification, and map
breaker rejections to a **retryable** error so the runner nacks with backoff
(a fast-fail is not a permanent failure — the job must survive until the
provider recovers):

```ts
import CircuitBreaker from "opossum";
import { createCircuitBreaker, isBreakerRejection, type CircuitBreakerConfig } from "../lib/circuit-breaker";

export function makeEmailHandler(
  mailer: Mailer,
  options: {
    breakerConfig?: CircuitBreakerConfig;
    breaker?: CircuitBreaker<[EmailJobPayload], { providerId: string }>;
  } = {},
): JobHandler {
  const sendBreaker =
    options.breaker ??
    createCircuitBreaker("mailer", (msg: EmailJobPayload) => mailer.send(msg), options.breakerConfig);

  return async (raw, ctx) => {
    const payload = validate(raw);
    let result: { providerId: string };
    try {
      result = await sendBreaker.fire(payload);
    } catch (err) {
      if (isBreakerRejection(err)) {
        // Circuit open / call timed out inside the breaker: fail fast as
        // retryable. retryAfterMs≈resetTimeout avoids instant re-hammering;
        // the runner caps it to BACKOFF_CAP_MS.
        throw new RetryableError(`circuit breaker rejected call: ${err.message}`, 30_000);
      }
      const status = errorStatus(err);
      if (status !== undefined && status >= 400 && status < 500 && status !== 429) {
        throw new PermanentError(`mailer rejected message (${status}): ${errorMessage(err)}`);
      }
      throw new RetryableError(`mailer unavailable: ${errorMessage(err)}`);
    }
    ctx.log.info("email sent", { providerId: result.providerId });
  };
}
```

Rules that follow from this shape:

1. **Breaker rejections are retryable, never permanent.** An open circuit
   says "downstream is struggling", not "this message is bad". DLQ-ing on
   breaker rejection would dump healthy jobs during an outage.
2. **Permanent classification stays downstream-driven** (provider 4xx,
   invalid payload) and must happen *outside/after* the breaker decision —
   a 4xx counted as a breaker failure can open the circuit spuriously;
   if the provider returns many legitimate 4xx counts, either accept the
   noise at a higher `errorThresholdPercentage` or map errors before the
   breaker sees them (document the choice).
3. **`cache: false` always** for side-effecting calls. Opossum's cache
   returns previous results for identical arguments — for sends/inserts
   that silently skips real work. Cache is only safe for pure reads, and
   even there prefer explicit caching.
4. **No fallback that fakes success.** `breaker.fallback(...)` may serve a
   stale/default value for *idempotent reads* (e.g. sync page fetch). For
   sends, writes, and report delivery there is no fallback — failure must
   propagate so the runner can nack/DLQ correctly. A fallback that swallows
   errors breaks ack/idempotency semantics.
5. **Timeout layering**: breaker `timeout` ≤ job timeout
   (`JOB_TIMEOUT_MS`). The breaker's timeout fires first and is classified
   retryable; the job-level `AbortController` remains as the outer guard.
6. **One breaker per downstream dependency.** Mail provider ≠ push provider
   ≠ storage ≠ sync source. Sharing one breaker lets one sick dependency
   block calls to a healthy one.
7. **Observe the breaker**: log `open`/`close`/`halfOpen` (template does via
   events), and expose `breaker.stats` / `breaker.status` beside the
   `/metrics` counters when alerting on downstream health. Alert on
   "circuit open > N minutes", not on every open.
8. **Workers must not create a breaker per message/job** — a fresh breaker
   has no failure history and protects nothing. Create at bootstrap, inject
   into handlers (as the template's `makeEmailHandler(mailer, { breaker })`
   shows), share across concurrency.

## Examples per job kind

**Notification** — one breaker per sending provider:

```ts
const mailBreaker = createCircuitBreaker("mail-provider", (m) => mailer.send(m));
const pushBreaker = createCircuitBreaker("push-provider", (m) => pushClient.send(m));
registry.set("notification.email.send", makeEmailHandler(mailer, { breaker: mailBreaker }));
registry.set("notification.push.send", makePushHandler(pushClient, { breaker: pushBreaker }));
```

**Report generation** — separate breakers for the data source and for
storage/delivery; a storage outage must not be masked as a source outage:

```ts
const sourceBreaker = createCircuitBreaker("report-source", (q) => sourceClient.fetch(q));
const storageBreaker = createCircuitBreaker("report-storage", (k, body) => storage.put(k, body));
const rows = await sourceBreaker.fire(query);          // breaker errors -> RetryableError
await storageBreaker.fire(artifactKey, bytes);        // publish only after build succeeds
```

**Data sync** — one breaker for the source, one for the destination; the
cursor advances only when `destBreaker.fire(...)` resolves, so an open
destination circuit pauses the run instead of skipping pages:

```ts
const page = await sourceBreaker.fire(cursor);
await destBreaker.fire(page.records);   // upsert page
await saveCursor(page.nextCursor);      // only after upsert success
```

A fallback is acceptable *only* on the sync source read path if a stale page
is semantically safe — and the job must then log that it served stale data.
Default: no fallback anywhere.

## Tuning starting points

| Option | Default | Raise/lower when |
|---|---|---|
| `timeout` | 10s | Provider p95 latency close to it → raise; calls hanging → lower |
| `resetTimeout` | 30s | Provider recovers slowly / rate-limited → raise (also the nack delay floor on rejection) |
| `errorThresholdPercentage` | 50 | Legit 4xx noise → raise; tiny volume → lower with care |
| `volumeThreshold` | 5 | Low-throughput queues open late; high-throughput may want 10–20 |
| `rollingCountTimeout` | 60s | Long incidents → widen so sparse failures still trip |

These are starting points, not constants: state the values chosen and why
in the delivery summary, especially when they differ from the template.

## Testing the breaker

With fakes through the runner (template `test/notification.test.ts` pattern):

1. Configure a breaker with tiny `volumeThreshold` (e.g. 3),
   `errorThresholdPercentage: 50`, long `resetTimeout` (so it stays open
   for the test's duration — no real timers/sleeps).
2. Drive `volumeThreshold` failing calls → assert downstream call count
   stops increasing on the next job while the outcome is still `retry`
   (breaker rejection is retryable, **not** DLQ).
3. Assert the breaker event/state (`breaker.opened`) and that a later
   success after reset would close it — only with fake/injected clocks or
   an explicit half-open trial; do not sleep real seconds in tests.

`opossum` runs under Bun as-is (CommonJS interop); keep the import confined
to `src/lib/circuit-breaker.ts` and job files that construct breakers, so a
future swap of breaker library touches one seam.
