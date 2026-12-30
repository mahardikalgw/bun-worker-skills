# bun-worker-skills

Agent skills for creating standalone background workers — small, independent
Bun/TypeScript processes triggered by a message queue, with no coupling to
any existing application or API.

## Skills in this repo

| Skill | What it does |
|---|---|
| [`bun-worker`](bun-worker/SKILL.md) | Build a standalone Bun worker from scratch: queue consumer/producer behind a swappable port (Tencent Cloud Message Queue, Cloudflare Queues, or in-memory), retry/backoff/DLQ, idempotency, Opossum circuit breakers, structured logging & monitoring, health checks, tests, and deployment. Includes job recipes for notifications, report generation, and data synchronization. Instruction-only skill — no template files; the agent scaffolds the worker from inline snippets. |

## bun-worker skill

### When it triggers

Useful whenever you ask an agent to create any of these:

- a **worker** / background job / queue consumer or producer
- a **notification sender** (email or push)
- a **report generator** (PDF/CSV/XLSX/JSON)
- a **data synchronizer** (pull → transform → upsert)
- anything "standalone Bun + queue" — even if the queue provider is undecided

Example prompts:

```text
Create a standalone Bun worker that sends email notifications from a Tencent CMQ queue.
```

```text
Buatkan worker Bun standalone untuk generate laporan PDF, trigger dari Cloudflare Queue,
dengan retry dan idempotency.
```

```text
I need a queue worker to sync records from an external API into our database.
Help me choose between Tencent CMQ and Cloudflare Queues.
```

### Settled defaults (the skill applies these without re-asking)

- **Runtime**: Bun + TypeScript, standalone project in its own directory.
  No imports from other projects, no shared models, no framework (no
  Nest/Fastify inside the worker). Talks to the outside only via HTTP APIs,
  queue ports, and env-injected config.
- **Trigger**: message queue (at-least-once delivery assumed everywhere).
- **Reliability**: retry with exponential backoff + jitter, capped attempts,
  dead-letter handling, poison-pill protection.
- **Circuit breaker**: every downstream call (mail/push provider, storage,
  source/destination API) goes through its own long-lived
  [Opossum](https://www.npmjs.com/package/opossum) circuit breaker — failures
  open the circuit and calls fail fast as retryable instead of hammering a
  down provider. See the dedicated section below.
- **Idempotency**: every job is claimed by a deterministic idempotency key
  before any side effect, so redeliveries never duplicate work.
- **Observability**: structured JSON logging with correlation IDs, plus
  `/health`, `/ready`, and `/metrics` endpoints.
- **Tests & deployment**: `bun:test` suite with fake downstreams, Dockerfile,
  and `bun build` single-binary instructions.

The skill asks you only about genuinely undecided choices: which queue,
which job kind/provider, payload shape, downstream APIs (env var *names*
only — never secret values in chat), and expected volume/timeouts.

### At a glance

| | Tencent CMQ | Cloudflare Queues | In-memory |
|---|---|---|---|
| Adapter | `queues/tencent-cmq.ts` | `queues/cloudflare.ts` + forwarder Worker | `queues/in-memory.ts` |
| How messages arrive | Bun long-polls `ReceiveMessage` | CF Worker forwarder POSTs batches to Bun `/ingest` | In-process array |
| Ack | `DeleteMessage` (receipt handle) | Forwarder `ack()` after Bun returns 202 | Remove from array |
| Retry on failure | Visibility timeout / nack | Forwarder `retry()` → queue redelivery | Requeue with delay |
| DLQ | CMQ dead-letter queue | CF `dead_letter_queue` binding | Inspectable list (tests) |
| Extra deployable | None | Tiny forwarder Worker (~60 lines) | — |
| Use for | Plain server/VPS polling | Already on Cloudflare / edge producers | Dev & tests only |

> **Important**: a long-running Bun process cannot poll Cloudflare Queues
> directly — Queues are consumed by Cloudflare Workers. The skill therefore
> specifies a thin forwarder Worker that bridges batches into the Bun worker
> over authenticated HTTP (full forwarder snippet in
> `references/queue-adapters.md`). The Tencent CMQ adapter is a documented
> skeleton; the in-memory and Cloudflare paths are specified with complete
> snippets in the references.

### Job recipes

One handler per job kind, registered by a stable `type` string
(e.g. `notification.email.send`). Full payloads, idempotency keys, error
classification, and test cases per recipe live in
[`bun-worker/references/job-recipes.md`](bun-worker/references/job-recipes.md).

| Job kind | `type` | Core pattern |
|---|---|---|
| Email / push notification | `notification.email.send`, `notification.push.send` | Claim idempotency → call provider behind an interface → log provider id (never body/tokens) |
| Report generation | `report.generate` | Fetch → build → publish to staging key → final destination; deterministic artifact key makes replays safe |
| Data synchronization | `sync.run`, `sync.entity` | Cursor per page; upsert with version guard; advance cursor only after the page commits |

Provider details for both queues (visibility timeouts, DLQ configuration,
auth, forwarder contract) are in
[`bun-worker/references/queue-adapters.md`](bun-worker/references/queue-adapters.md).

### Circuit breaker (Opossum) — example usage

Retry decides *when* a failed job returns; the circuit breaker decides
whether to call a struggling downstream at all. Every external call goes
through its own long-lived breaker (one per provider/endpoint, created at
bootstrap — never per message). Create `src/lib/circuit-breaker.ts` in the
generated worker from the snippet in
[`bun-worker/references/circuit-breaker.md`](bun-worker/references/circuit-breaker.md)
(pattern, tuning, and per-job-kind examples).

```ts
import CircuitBreaker from "opossum";
import { createCircuitBreaker, isBreakerRejection } from "./lib/circuit-breaker";

// One breaker per downstream. cache:false — identical args must still execute.
const mailBreaker = createCircuitBreaker("mailer", (msg) => mailer.send(msg), {
  timeoutMs: 10_000, resetTimeoutMs: 30_000,
  errorThresholdPercentage: 50, volumeThreshold: 5, rollingCountTimeoutMs: 60_000,
});

try {
  const result = await mailBreaker.fire(payload);
} catch (err) {
  if (isBreakerRejection(err)) {
    // Open circuit / breaker timeout: fail fast as RETRYABLE (runner nacks
    // with backoff). Never DLQ on breaker rejection — the job is healthy,
    // the provider is not.
    throw new RetryableError(`circuit breaker rejected call: ${err.message}`, 30_000);
  }
  // ...existing classification: provider 4xx -> PermanentError, else RetryableError
}
```

Same pattern per job kind: notification = one breaker per mail/push
provider; report = separate breakers for the data source and for
storage/delivery; sync = source breaker + destination breaker, cursor
advances only after the destination call succeeds. No fallback that fakes
success for sends/writes (fallback only for idempotent reads, logged).
Options are env-tunable via `CIRCUIT_*` variables.

### How a generated worker is structured

```text
<your-worker-project>/
├── package.json            # bun run dev / start / test / typecheck
├── Dockerfile              # oven/bun based
├── .env.example            # every variable documented, placeholders only
└── src/
    ├── index.ts            # bootstrap + graceful shutdown
    ├── config.ts           # env parsing, fail-fast validation
    ├── http.ts             # /health /ready /metrics (+ /ingest for Cloudflare)
    ├── queues/             # port.ts · in-memory.ts · tencent-cmq.ts · cloudflare.ts
    ├── jobs/               # registry.ts + one handler file per job kind
    └── lib/                # logger · errors · idempotency · runner · circuit-breaker (Opossum)
```

```mermaid
flowchart LR
  P[Producer] -->|send envelope| Q{QueuePort}
  Q --> R[Runner]
  R -->|claim idempotencyKey| S[(Idempotency store)]
  R --> H[Job handler]
  H --> D[Downstream API<br/>email · push · storage · DB]
  R -->|success| A[Ack]
  R -->|retryable| N[Nack + backoff]
  R -->|permanent / max attempts| DLQ[Dead-letter queue]
```

Semantics the runner enforces for every message: claim before side effects,
ack only after success is persisted, permanent errors go straight to DLQ,
retryable errors back off with full jitter up to a cap, attempts are capped
(poison messages cannot loop forever), per-job timeout via `AbortController`,
bounded concurrency, and graceful drain on `SIGTERM`/`SIGINT`.

## Installation

Requirements: [Bun](https://bun.sh) 1.x and an agent that supports skills
(SKILL.md format).

**Via the skills CLI** (recommended):

```bash
npx skills add mahardikalgw/bun-worker-skills
```

**Manually** — copy the skill folder into your project's skills directory:

```bash
git clone https://github.com/mahardikalgw/bun-worker-skills.git
cp -R bun-worker-skills/bun-worker <your-project>/.agents/skills/bun-worker
```

Then ask your agent to build a worker (see examples above); it will load
`SKILL.md` and scaffold the project from its inline snippets — this skill
ships no template files.

## Quick start

There is no template to copy: install the skill (above), then prompt your
agent with a job, e.g.:

```text
Create a standalone Bun worker that sends email notifications from a
Tencent CMQ queue, with retry, idempotency, and a circuit breaker on the
mail provider.
```

The agent scaffolds the project layout from `SKILL.md` §2, implements the
chosen queue adapter behind the port, wires the downstream client, and
adds tests. In the generated project you then run:

```bash
bun install
bun test
bun run typecheck
bun run start
curl localhost:8080/health  # {"status":"ok"}
curl localhost:8080/metrics # counters: received/succeeded/retried/dlq/...
```

Set env in the generated project's `.env` (start from the variables below;
the agent documents them in its `.env.example`).

### Configuration (main variables)

| Variable | Default | Meaning |
|---|---|---|
| `QUEUE_DRIVER` | `memory` | `memory` \| `tencent-cmq` \| `cloudflare` |
| `PORT` | `8080` | Health/metrics (and `/ingest`) HTTP port |
| `CONCURRENCY` | `5` | Max jobs processed at once |
| `JOB_TIMEOUT_MS` | `60000` | Per-job timeout (abort signal) |
| `MAX_ATTEMPTS` | `5` | Deliveries before DLQ |
| `BACKOFF_BASE_MS` / `BACKOFF_CAP_MS` | `1000` / `300000` | Exponential backoff with jitter |
| `IDEMPOTENCY_DRIVER` | `memory` | `memory` \| `sqlite` (Bun SQLite file) |
| `IDEMPOTENCY_TTL_MS` | `3600000` | In-flight claim expiry |
| `CMQ_*`, `TENCENT_*` | — | Tencent CMQ queue names & credentials |
| `INGEST_TOKEN`, `CLOUDFLARE_FORWARDER_URL` | — | Cloudflare forwarder bridge |

Document every variable in the generated worker's `.env.example`. The worker
fails fast at boot on missing/invalid variables and never prints secret
values.

### Deployment

- **Local / process manager**: `bun run start` (handles SIGTERM drain;
  give your supervisor a grace period longer than `DRAIN_MS`, default 30s).
- **Container**: a Dockerfile based on `oven/bun` (the skill specifies it; scaffold it in the generated project).
- **Single binary**: `bun build --target=bun` or `--compile`.
- **Cloudflare path**: additionally deploy the forwarder with
  `wrangler deploy` after creating the queue and DLQ
  (`wrangler queues create jobs && wrangler queues create jobs-dlq`).

## Extending

- **New job kind**: add `src/jobs/<name>.ts` (validate payload → injected
  downstream interface → classify errors), register its `type` in
  `registry.ts`, derive a deterministic idempotency key on the producer
  side, and add tests with the in-memory adapter. New recipes belong in
  `bun-worker/references/job-recipes.md`.
- **New queue provider**: implement the `QueuePort` interface
  (`startConsumer`, `send`, `sendToDlq`, `stop`, `close`) in one new adapter
  file; handlers and the runner do not change. Document the mapping in
  `bun-worker/references/queue-adapters.md`.
- **Skill snippet changes**: when editing code blocks in `SKILL.md` or
  `references/`, keep them self-consistent (names, imports, config keys) —
  agents copy these snippets verbatim into generated workers.

## Repository layout

```text
bun-worker-skills/
├── README.md
└── bun-worker/
    ├── SKILL.md                        # the skill itself
    ├── references/
    │   ├── queue-adapters.md           # Tencent CMQ & Cloudflare adapter contracts
    │   ├── circuit-breaker.md          # Opossum circuit breaker pattern, tuning, examples
    │   └── job-recipes.md              # notification / report / sync recipes
    └── (instruction-only — no templates/ directory)
```

## Contributing

Issues and PRs welcome. This repo is instruction-only (no template code):
changes land in `SKILL.md` and `references/`. Keep snippets consistent and
accurate (library APIs verified against current docs), and cover new
behavior (retry, idempotency, circuit breaker, timeout, shutdown) in the
skill text and its references.

## License

No license file yet — all rights reserved by default. Add one before reusing
in distributed projects.
