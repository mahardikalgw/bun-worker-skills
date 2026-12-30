/**
 * Thin Cloudflare Worker forwarder for Cloudflare Queues.
 * No business logic: queue() POSTs batches to the Bun worker's /ingest;
 * fetch() POST /enqueue calls the Queue binding send().
 * Deploy: see wrangler.toml. Set WORKER_URL + INGEST_TOKEN as secrets/vars.
 */

/** Minimal local shape of the Cloudflare Queues producer binding. */
interface QueueBinding {
  send(body: unknown): Promise<void>;
}

interface Env {
  QUEUE: QueueBinding;
  WORKER_URL: string;
  INGEST_TOKEN: string;
}

interface QueueMessageLike {
  body: unknown;
  attempts: number;
  ack(): void;
  retry(): void;
}

export default {
  async queue(batch: { messages: QueueMessageLike[] }, env: Env): Promise<void> {
    const envelopes = batch.messages.map((m) => m.body);
    let res: Response;
    try {
      res = await fetch(`${env.WORKER_URL}/ingest`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${env.INGEST_TOKEN}`,
          "content-type": "application/json",
        },
        body: JSON.stringify(envelopes),
      });
    } catch {
      for (const m of batch.messages) m.retry();
      return;
    }
    if (res.ok) {
      for (const m of batch.messages) m.ack();
    } else {
      // Whole-batch retry; Bun-side idempotency makes reprocessing safe.
      for (const m of batch.messages) m.retry();
    }
  },

  async fetch(req: Request, env: Env): Promise<Response> {
    const url = new URL(req.url);
    if (req.method !== "POST" || url.pathname !== "/enqueue") {
      return Response.json({ error: "not found" }, { status: 404 });
    }
    const auth = req.headers.get("authorization") ?? "";
    if (auth !== `Bearer ${env.INGEST_TOKEN}`) {
      return Response.json({ error: "unauthorized" }, { status: 401 });
    }
    const body: unknown = await req.json().catch(() => null);
    if (body === null) return Response.json({ error: "invalid json" }, { status: 400 });
    await env.QUEUE.send(body);
    return Response.json({ ok: true }, { status: 201 });
  },
};
