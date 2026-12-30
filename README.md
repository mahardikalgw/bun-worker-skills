# bun-worker-skills

Agent skills for building standalone workers.

## Skills

- [`bun-worker`](bun-worker/SKILL.md) — Build standalone Bun/TypeScript
  workers (not linked to any existing app/API) triggered by a message queue.
  The queue sits behind a port with swappable adapters for Tencent Cloud
  Message Queue (CMQ, long-polling) and Cloudflare Queues (via a thin
  Cloudflare Worker forwarder), plus an in-memory adapter for dev/tests.
  Covers retry/backoff/DLQ, idempotency, structured logging/monitoring,
  health checks, tests, and deployment. Includes job recipes for
  notifications (email/push), report generation, and data synchronization,
  plus a runnable standalone-worker template.

## Install

```bash
npx skills add mahardikalgw/bun-worker-skills
```

or copy the `bun-worker/` folder into your project's `.agents/skills/`.
