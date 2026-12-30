---
name: bun-worker
description: "Build standalone Bun/TypeScript workers (not linked to any existing app/API) triggered by a message queue. Use when asked to create a worker, background job, queue consumer/producer, notification sender (email/push), report generator, or data synchronizer. Default runtime is Bun standalone; the queue is behind a port with swappable adapters for Tencent Cloud Message Queue (CMQ, long-polling) and Cloudflare Queues (via a thin Cloudflare Worker forwarder), plus an in-memory adapter for dev/tests. Covers retry/backoff/DLQ, idempotency, Opossum circuit breakers on every downstream call, structured logging/monitoring, health checks, tests, and deployment."
---

# Bun Worker (standalone)

Create a small, standalone Bun + TypeScript worker in its **own directory/project**.
Never couple it to an existing app (e.g. `pusaka-api`, `pusaka-app`) unless the
user explicitly asks: no imports from another project, no shared DB models,
no assuming its modules/env. It talks to other systems only through HTTP APIs,
queue ports, and env-injected config the user provides.

This skill ships **no template files**: scaffold the project yourself from
the layout in §2 and the inline snippets in this skill and its references,
adapted to the job (names, payload, downstream clients, chosen queue).

## 0. Ask first — only what is genuinely undecided

The settled defaults (do not re-ask): **Bun standalone, queue-triggered,
retry + backoff + DLQ, idempotency, structured logging/monitoring, tests,
deployment.** See `references/job-recipes.md` for the three standard job kinds.

Ask the user (one short round) only for material choices not yet given:

1. **Queue**: Tencent CMQ, Cloudflare Queues, or in-memory/local only?
2. **Job kind**: notification (email/push — which provider?), report generation
   (format/source?), data sync (source → destination?), or custom?
3. **Payload**: what fields arrive in the message? Who produces it?
4. **Side effects**: which external API/DB/credentials (env var names only —
   never ask for secret values in chat; reference them by env name).
5. **Freshness/volume**: expected throughput, max runtime per job, schedule
   (if any) — only if it changes concurrency/timeout choices.

If the user already answered some of these, use those answers silently.
Never invent a provider, credential, endpoint, or queue name.

## 1. Architecture — queue behind a port

Domain/handler code must never import a concrete queue SDK. Everything goes
through `src/queues/port.ts`:

```ts
export interface JobEnvelope<T = unknown> {
  id: string;              // unique per message (provider message id ok)
  idempotencyKey: string;  // stable across redeliveries of the same logical job
  type: string;            // e.g. "notification.email.send"
  payload: T;
  attempts: number;        // deliveries so far (0-based)
  correlationId: string;   // trace id across producer → worker → downstream
  enqueuedAt: string;      // ISO timestamp
}

export interface IncomingMessage<T = unknown> {
  envelope: JobEnvelope<T>;
  receipt: string;  // opaque handle for ack/nack; provider-specific
}

export interface QueuePort {
  consume(opts: {
    batchSize: number;
    waitSeconds: number;   // long-poll window
    onMessage: (msg: IncomingMessage) => Promise<void>;
  }): Promise<void>;       // resolves on graceful stop
  ack(receipt: string): Promise<void>;
  nack(receipt: string, opts: { retryDelayMs?: number }): Promise<void>;
  send<T>(env: JobEnvelope<T>): Promise<void>;           // producer side
  sendToDlq<T>(env: JobEnvelope<T>, reason: string): Promise<void>;
  close(): Promise<void>;
}
```

Adapters (implement the port; pick ONE primary per deployment via env):

| Adapter | File | Mechanics |
|---|---|---|
| In-memory | `queues/in-memory.ts` | Dev/tests/local. No durability — never for production. |
| Tencent CMQ | `queues/tencent-cmq.ts` | Long-poll `ReceiveMessage` (CMQ API, signed requests or official SDK behind this file only); ack = `DeleteMessage` with receipt handle; nack = leave message / rely on visibility timeout, or requeue with delay via provider mechanism; DLQ = CMQ dead-letter queue configured on the queue. |
| Cloudflare Queues | `queues/cloudflare.ts` + `cloudflare-forwarder/` | Cloudflare Queues are consumed by a **Cloudflare Worker**, not by a long-running Bun process. So: ship a tiny CF Worker whose `queue()` handler POSTs each batch to this worker's authenticated `/ingest` HTTP endpoint (Bun.serve), and this worker acks back over the response; the CF Worker acks messages only after `202`, otherwise retries (its `max_retries` → DLQ binding). Producing from Bun: POST to the same forwarder's `/enqueue` endpoint, which calls the Queue binding `send()`. Do NOT claim Bun can poll Cloudflare Queues directly. |

Details and pitfalls per provider: `references/queue-adapters.md`. Read it
before writing adapter code for a chosen provider — do not guess SDK/API shapes.

Selection is config, not code branching in handlers:

```ts
// src/config.ts — QUEUE_DRIVER=tencent-cmq | cloudflare | memory
```

## 2. Project layout

```
<worker-project>/
  package.json            # bun scripts: dev, start, test, typecheck
  tsconfig.json
  .env.example            # every var documented, placeholders only
  Dockerfile              # oven/bun based
  src/
    index.ts              # bootstrap: build port+handlers, start runner, graceful shutdown
    config.ts             # env parsing + validation (fail fast, clear message)
    http.ts               # /health, /ready, /metrics, and /ingest (Cloudflare adapter only)
    queues/port.ts  memory.ts  tencent-cmq.ts  cloudflare.ts
    jobs/registry.ts      # type-string → handler map
    jobs/<job-name>.ts    # one file per job kind, handler only (no queue code)
    lib/logger.ts         # structured JSON logger w/ correlationId
    lib/errors.ts         # RetryableError vs PermanentError
    lib/idempotency.ts    # IdempotencyStore port + in-memory / Bun SQLite impls
    lib/runner.ts         # poll loop, bounded concurrency, timeout, ack/nack policy
    lib/circuit-breaker.ts # Opossum factory: one breaker per downstream (references/circuit-breaker.md)
  test/
    <job-name>.test.ts    # bun:test, in-memory queue, fake downstream clients
```

Keep it boring: no framework (no Nest/Fastify) inside a standalone worker.
Bun.serve for the tiny HTTP surface; `bun:test` for tests. Dependencies stay
minimal: `opossum` (circuit breakers on downstream calls, mandatory) plus a
mail/push/storage SDK only when the user chose that provider.

## 3. Non-negotiable job semantics

Queues are **at-least-once**: the same message can arrive twice, arrive after
its ack appeared to fail, or arrive out of order. Every handler must be
designed for that. Redelivery is normal operation, not an edge case.

1. **Idempotency first.** Before any side effect, claim `idempotencyKey` in
   the store (`lib/idempotency.ts`):
   - already `done` → ack immediately, skip work;
   - already `in-flight` → nack with short delay (another attempt owns it);
   - else mark `in-flight` (with TTL > job timeout), run, mark `done`.
   Producer side: derive the key deterministically
   (`<type>:<entityId>:<action>`, never a random UUID per send attempt) so
   producer retries don't create duplicate logical jobs.
   Store choice: in-memory only for tests/single-process dev; **Bun SQLite
   (`bun:sqlite`)** for a standalone deploy; a real DB only if the user
   provides one. State this tradeoff in the summary.
2. **Ack only after success.** Ack after the handler's side effects complete
   AND the idempotency `done` mark is persisted. Never ack-then-process.
3. **Retry vs permanent.** Throw `RetryableError` (downstream 5xx/timeout/
   rate-limit) → nack with backoff; throw `PermanentError` (validation,
   4xx that won't heal, unknown payload type) → DLQ immediately, no retries.
   Unknown `type` in the registry is permanent — never crash-loop on it.
4. **Backoff + jitter + cap.** Delay = `min(cap, base * 2^attempts)` with
   full jitter (random in `[0, delay]`); defaults: base 1s, cap 5min,
   `maxAttempts` default 5 (configurable per queue/job). On exceeding
   attempts → DLQ with reason `max-attempts-exceeded`, then ack the original.
5. **Poison-pill guard.** A message that always fails must end in DLQ, never
   loop forever and never block the queue: per-message attempt counting
   lives in the envelope/provider, and the runner enforces the cap even if
   the provider's redelivery is unbounded.
6. **Per-job timeout.** Wrap every handler in an `AbortController` timeout
   (default 60s, config `JOB_TIMEOUT_MS`); on timeout treat as retryable.
   Long jobs (report generation) must heartbeat/extend visibility where the
   provider supports it, or raise their own timeout explicitly.
7. **Bounded concurrency.** Runner processes at most `CONCURRENCY` messages
   at once (default 5); long-poll batch size ≤ concurrency. No unbounded
   `Promise.all` over a batch.
8. **Graceful shutdown.** On `SIGTERM`/`SIGINT`: stop polling, let in-flight
   jobs finish (up to a drain deadline, default 30s), then ack/nack, close
   the port, exit 0. Unacked in-flight messages return to the queue via
   visibility timeout — that is the safety net, not an error.
9. **Validate payloads at the boundary.** Handlers receive `unknown`;
   validate shape before use (hand-written guards or a schema lib only if
   already chosen). Invalid shape = `PermanentError` → DLQ with reason.
10. **Shutdown-safe idempotency TTL.** In-flight marks expire
    (`IDEMPOTENCY_TTL_MS`, default 1h) so a crashed worker's job can run again.
11. **Circuit breaker on every downstream call (Opossum, mandatory).** Wrap
   each external dependency (mail/push provider, storage, source/destination
   API) in its own long-lived Opossum circuit breaker created at bootstrap
   (`src/lib/circuit-breaker.ts`, snippet in references/circuit-breaker.md) — one breaker per
   downstream, never per message. Call it with `breaker.fire(...)`; map
   breaker-generated rejections (open circuit, breaker timeout — detect via
   `CircuitBreaker.isOurError(err)`) to `RetryableError` so the runner nacks
   with backoff instead of DLQ-ing healthy jobs during an outage.
   `cache: false` always for side-effecting calls; no fallback that fakes
   success for sends/writes (fallback only for idempotent reads, logged).
   Breaker timeout ≤ job timeout. Full pattern, tuning, per-job-kind
   examples, and testing: `references/circuit-breaker.md` — read it before
   wiring any downstream client.

## 4. Logging & monitoring (always)

- Structured JSON logs to stdout (one object per line), fields:
  `ts, level, jobType, messageId, idempotencyKey, correlationId, attempt,
  durationMs, outcome` (`success|retry|dlq|skipped-duplicate|failed`).
  Never log payload secrets/PII, tokens, or full email bodies — log ids and
  sizes.
- `lib/logger.ts` is the only logging entry point in the worker; no ad-hoc
  `console.log` in handlers.
- HTTP surface (`Bun.serve`, `http.ts`):
  - `GET /health` — process up (liveness).
  - `GET /ready` — queue port reachable + idempotency store usable.
  - `GET /metrics` — counters: received, succeeded, failed, retried, dlq,
    duplicatesSkipped, inFlight; gauges: queue lag if the provider exposes
    it. Plain-text or JSON — keep dependency-free.
  - `POST /ingest` — Cloudflare adapter only; requires bearer token
    (`INGEST_TOKEN`), verifies it constantly (`timingSafeEqual`-style),
    returns 202 only after durable enqueue into the internal pipeline.
- Alerting hook: a `onDlq` callback in config/handlers is where the user
  plugs Slack/webhook/email alerting. Log a `level:"error"` line on every
  DLQ send; do not build an alerting system unasked.
- Circuit-breaker telemetry: log `open`/`close`/`halfOpen` events (wire them
  in `lib/circuit-breaker.ts`) and expose breaker `stats`/`status` next to
  `/metrics`; alert on "circuit open" duration, not on each open.

## 5. Job recipes

One handler file per job kind in `jobs/`, registered by `type` string.
Full patterns (payloads, idempotency keys, downstream calls, failure modes)
for the three standard kinds — **notification**, **report generation**,
**data sync** — are in `references/job-recipes.md`. Read the matching section
before writing that handler; do not improvise payloads.

Handler signature:

```ts
export interface JobContext {
  correlationId: string;
  attempt: number;
  signal: AbortSignal;   // fires on timeout/shutdown
  log: Logger;           // pre-bound with ids
}
export type JobHandler<T> = (payload: T, ctx: JobContext) => Promise<void>;
```

## 6. Tests (bun:test) — required in the same change

Run with `bun test`. Cover, minimum:

1. Happy path: message → handler called once with validated payload → ack.
2. Duplicate delivery: same `idempotencyKey` twice → side effect once,
   second acked as duplicate.
3. Retryable failure → nack with delay ≥ 0 and ≤ cap; repeated failures
   past `maxAttempts` → DLQ send + ack.
4. Permanent failure (bad payload / unknown type) → DLQ immediately, no retry.
5. Handler timeout → treated retryable, `AbortSignal` observed by handler.
6. Graceful shutdown: in-flight job completes, no new polls after stop.

Use the in-memory adapter + fake downstream clients (functions/objects
injected into the handler), never real cloud queues or real email/push in
tests. No network in unit tests.

## 7. Deployment

- `bun run start` locally; `Dockerfile` (oven/bun) for containers;
  `bun build --target=bun` (or `--compile` for a single binary) when the
  user wants a bare executable. § in `references/queue-adapters.md` covers
  per-provider deploy notes (CMQ queue config incl. visibility timeout &
  DLQ; CF Worker + wrangler queues binding for the forwarder).
- Env-only config (`.env.example` lists all): `QUEUE_DRIVER`,
  provider names/ids, credentials, `CONCURRENCY`, `JOB_TIMEOUT_MS`,
  `MAX_ATTEMPTS`, backoff params, `PORT` (HTTP surface), `INGEST_TOKEN`
  (cloudflare only), job-specific downstream base URLs/keys.
- Fail fast at boot on missing/invalid env with the variable name in the
  message. Never print secret values while validating.
- Container/process must handle `SIGTERM` (see §3.8) — state the drain
  deadline in the deploy summary so orchestrator grace periods exceed it.

## 8. Workflow when creating a worker

1. Resolve §0 questions (ask only what's missing).
2. Scaffold the project in §2's layout (write files from the snippets in
   this skill + references; `bun install` for `opossum` + `@types/opossum`).
3. Implement the chosen queue adapter behind the port (§1) — plus the
   in-memory adapter, which always ships for tests.
4. Define envelope `type` strings + payload types; write handlers per recipe.
5. Wire downstream clients behind small interfaces in `jobs/<name>.ts`
   (so tests fake them; real impls read config from env).
6. Register handlers in `jobs/registry.ts`; set queue/DLQ config docs.
7. Write tests (§6) and run: `bun test`, `bun run typecheck`, and a local
   smoke run (`QUEUE_DRIVER=memory bun run start`, send a test message via
   the in-memory producer path or `/ingest`).
8. Summarize: chosen adapter + why, idempotency store chosen, DLQ/monitoring
   wiring, env vars to set, how to run/test/deploy. Name every assumption
   made for undecided §0 items.

## Red flags — stop and fix before delivering

- Handler imports a queue SDK, or queue code lives inside a handler.
- Ack before side effects, or no idempotency claim before side effects.
- Catch-all `catch` that retries everything (permanent errors looping).
- Downstream call without a circuit breaker, a breaker created per message,
  `cache: true` on side-effecting calls, a fallback that fakes success for
  sends/writes, or breaker rejections classified as permanent/DLQ.
- `console.log` scattered in handlers; secrets/PII in log lines.
- Unbounded concurrency or unbounded batch `Promise.all`.
- Tests hitting real cloud/email/push endpoints.
- Bun process claimed to "poll Cloudflare Queues" directly.
- Worker imports from `pusaka-api`/`pusaka-app` or other projects.
