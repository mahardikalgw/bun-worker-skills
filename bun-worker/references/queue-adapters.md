# Queue adapters — Tencent CMQ & Cloudflare Queues

Read this before implementing/changing an adapter. The port interface is in
SKILL.md §1 (`src/queues/port.ts` in the generated worker); handlers never
change when the adapter changes. Verify current provider API details against
docs at build time — names below are the stable concepts, not a substitute
for checking signatures.

## Shared rules for every adapter

- **At-least-once**: assume duplicates, redelivery after visibility timeout,
  and out-of-order delivery. This is why idempotency (§3 of SKILL.md) exists.
- **Ack = delete/complete the message.** Only ack after handler success +
  idempotency `done` persisted.
- **Nack = make it come back later.** Prefer the provider's native delayed
  redelivery; if unsupported, leave it to visibility-timeout expiry (message
  becomes visible again) — but then backoff is provider-controlled, say so.
- **DLQ**: prefer the provider's built-in dead-letter queue. `sendToDlq` is
  the fallback/manual path (e.g. permanent validation failures the provider
  can't classify). Always send a reason string with DLQ messages.
- Map provider message id → `envelope.id`, provider receipt handle →
  `IncomingMessage.receipt`, and carry `idempotencyKey`, `type`,
  `correlationId`, `attempts` inside the message body (JSON), not provider
  metadata — metadata support varies.

## Tencent Cloud Message Queue (CMQ)

Model: named queues (and topics for fan-out). A consumer **long-polls**
`ReceiveMessage`: it blocks up to a wait window for messages, gets messages
with a **receipt handle** and a **visibility timeout** — while invisible,
other consumers can't take them; if not deleted by then, they reappear.

Adapter mapping (`queues/tencent-cmq.ts`):

| Port op | CMQ operation |
|---|---|
| `consume` | Repeated `ReceiveMessage` long-poll (`waitSeconds` up to provider max, e.g. 30s), `batchSize` ≤ provider max messages per receive |
| `ack(receipt)` | `DeleteMessage` with the receipt handle |
| `nack(receipt, {retryDelayMs})` | If the API supports changing visibility/delayed requeue, use it; otherwise do nothing (visibility expiry redelivers) and rely on attempt counting in the body + DLQ cap in the runner |
| `send(envelope)` | `SendMessage` with JSON body; delay via provider delay parameter if needed |
| `sendToDlq` | `SendMessage` to the configured DLQ queue name |
| `close()` | Stop the poll loop after current batch |

Queue configuration to document for the user (console or API):
visibility timeout > max job duration (default suggestion: 120s for
60s-timeout jobs, or ≥ 2× timeout); max receive count → CMQ dead-letter
queue (set it, plus the runner's own cap as belt-and-braces); retention
period long enough to debug DLQ (e.g. 3–7 days).

Auth: Tencent Cloud API signing / official SDK. Keep ALL of that inside
`tencent-cmq.ts`: credentials come from env (`TENCENT_SECRET_ID`,
`TENCENT_SECRET_KEY`, region/endpoint), never hardcoded, never logged.
If payload size or throughput limits bite, check CMQ message-size and
in-flight limits in current docs before blaming the code.

Prefer the official SDK if the user approves the dependency (it's the
vendor-supported path); otherwise implement signed HTTP requests in the
adapter file only. Either way the port stays SDK-free.

## Cloudflare Queues

Model: **producer → queue → Worker consumer**. Queues are consumed by a
Cloudflare Worker invoked with batches (`batch.messages`, each with
`ack()` / `retry()`); a long-running Bun process **cannot poll** a
Cloudflare Queue. Any design claiming otherwise is wrong — stop and fix it.

Required bridge — a small forwarder Worker you scaffold yourself
(`cloudflare-forwarder/worker.ts` in the generated worker project):

```
Producer ──send()──▶ Cloudflare Queue ──▶ CF Worker (forwarder)
                                            │ queue() handler
                                            ▼  POST /ingest  (Bearer INGEST_TOKEN)
                                     Bun worker (this project)
                                            ▲ 202 = batched ack signal
CF Worker: ack() each message only after Bun returns 2xx for the batch;
           retry() otherwise (with the queue's max_retries/backoff config)
Producing from Bun: POST /enqueue to the CF Worker (shared token) →
           env.QUEUE.send(envelope)  (or sendBatch for many)
```

Forwarder responsibilities (small, no business logic):
- `queue()` handler: forward `batch.messages[].body` (+ ids/`attempts`
  from `message.attempts`) as JSON array to Bun `POST /ingest`;
  on 202 → `ack()` all; on non-2xx/network error → `retry()` all.
- `fetch()` handler: `POST /enqueue` (token-checked) → `env.QUEUE.send(body)`;
  optionally `POST /enqueue-batch`. Nothing else.

Minimal forwarder (write roughly this; no business logic):

```ts
interface Env { QUEUE: { send(body: unknown): Promise<void> }; WORKER_URL: string; INGEST_TOKEN: string }

export default {
  async queue(batch, env: Env) {
    let res: Response;
    try {
      res = await fetch(`${env.WORKER_URL}/ingest`, {
        method: "POST",
        headers: { authorization: `Bearer ${env.INGEST_TOKEN}`, "content-type": "application/json" },
        body: JSON.stringify(batch.messages.map((m) => m.body)),
      });
    } catch { batch.messages.forEach((m) => m.retry()); return; }
    batch.messages.forEach((m) => (res.ok ? m.ack() : m.retry()));
  },
  async fetch(req: Request, env: Env) {
    if (req.method !== "POST" || new URL(req.url).pathname !== "/enqueue")
      return Response.json({ error: "not found" }, { status: 404 });
    if ((req.headers.get("authorization") ?? "") !== `Bearer ${env.INGEST_TOKEN}`)
      return Response.json({ error: "unauthorized" }, { status: 401 });
    const body: unknown = await req.json().catch(() => null);
    if (body === null) return Response.json({ error: "invalid json" }, { status: 400 });
    await env.QUEUE.send(body);
    return Response.json({ ok: true }, { status: 201 });
  },
};
```

- Config: queue binding in `wrangler.toml` (`[[queues.producers]]` +
  `[[queues.consumers]]` with `max_batch_size`, `max_retries`,
  `dead_letter_queue` pointing at a DLQ queue). `max_retries` here is the
  CF-side cap; the Bun runner's cap + DLQ send is the app-side cap — both
  should exist; CF DLQ is the final resting place after retries exhaust.

Bun side (`queues/cloudflare.ts`):
- `consume`: Bun.serve `http.ts` exposes `POST /ingest`; each received item
  enters the same runner pipeline as polled messages (idempotency →
  handler → outcome). Receipt = the CF message id; but ack/nack to CF is
  expressed as the HTTP response, so this adapter collects batch outcomes
  and the `/ingest` response encodes them: 202 when every message is
  acked-or-DLQed; 207/multi-status or explicit per-id results when the
  forwarder supports partial ack (simpler default: whole-batch semantics —
  failures get CF `retry()` and Bun-side idempotency makes reprocessing
  safe). Prefer whole-batch retry + idempotency over clever partial ack.
- `send`: POST to forwarder `/enqueue` with token; treat non-2xx as a
  retryable producer failure.
- `sendToDlq`: POST a `type:"dlq"` envelope (or a dedicated DLQ queue
  binding in the forwarder) with the reason in the body.
- Security: `INGEST_TOKEN` bearer on both directions, constant-time
  compare, reject unknown content types, cap ingest body size.

Deploy notes: `wrangler queues create <name>` (+ DLQ), `wrangler deploy`
for the forwarder; Bun worker deploys anywhere Bun runs. Document both
steps; the forwarder is ~40 lines — keep it that way, no logic creep.

## In-memory adapter (dev/tests only)

Implement `queues/in-memory.ts` as an array-backed FIFO with the same port
semantics (ack removes, nack requeues with delay, DLQ list inspectable by
tests). Durability: none. Use it for `bun test` and local smoke runs;
never set `QUEUE_DRIVER=memory` in production config/docs examples.

## Choosing for the user

Ask (SKILL.md §0) — then recommend briefly:
- Already on Tencent Cloud / need server-side polling from a plain VPS →
  **CMQ** (simplest true standalone: one Bun process, no extra deployable).
- Already on Cloudflare / edge producers / want CF retries+DLQ managed →
  **Cloudflare Queues via forwarder** (one extra tiny deployable, but
  managed redelivery). Cost the extra hop honestly in the summary.
- Local dev/tests → in-memory always, regardless of production choice.
