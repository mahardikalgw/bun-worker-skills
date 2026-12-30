# Standalone worker (Bun)

Template copied from the `bun-worker` skill. Standalone: no imports from
any other project. Queue access goes through `src/queues/port.ts`.

## Run

```bash
cp .env.example .env   # adjust values
bun install
bun run start          # QUEUE_DRIVER=memory by default (dev only)
bun test
bun run typecheck
```

## Pick your queue

- `memory` — dev/tests only, no durability.
- `tencent-cmq` — implement `src/queues/tencent-cmq.ts` per the skill's
  `references/queue-adapters.md` (long-poll ReceiveMessage), set env.
- `cloudflare` — deploy `cloudflare-forwarder/` (wrangler), set
  `INGEST_TOKEN` + `CLOUDFLARE_FORWARDER_URL`. Bun cannot poll Cloudflare
  Queues directly; the forwarder POSTs batches to `/ingest`.

## Add a job

1. Create `src/jobs/<name>.ts` exporting a handler + its payload type.
2. Validate payload at the boundary; throw `RetryableError` /
   `PermanentError` from `src/lib/errors.ts`.
3. Register it in `src/jobs/registry.ts` under a stable `type` string.
4. Deterministic idempotency key on the producer side:
   `<type>:<entityId>:<action>`.
5. Add tests in `test/` with the in-memory adapter and fake downstreams.
6. Wrap every downstream call in a circuit breaker (`src/lib/circuit-breaker.ts`,
   Opossum — one breaker per downstream, created once at bootstrap; breaker
   rejections map to `RetryableError`, never DLQ). See the skill's
   `references/circuit-breaker.md` for the pattern, tuning, and examples
   per job kind. Env: `CIRCUIT_*` in `.env.example`.

Health/metrics: `GET /health`, `/ready`, `/metrics` on `PORT`.
