import type { Config } from "./config";
import type { JobEnvelope } from "./queues/port";
import type { CloudflareQueue } from "./queues/cloudflare";
import type { Runner } from "./lib/runner";
import { log } from "./lib/logger";

function tokenOk(req: Request, expected: string): boolean {
  const header = req.headers.get("authorization") ?? "";
  const supplied = header.startsWith("Bearer ") ? header.slice(7) : "";
  if (supplied.length !== expected.length) return false;
  let diff = 0;
  for (let i = 0; i < supplied.length; i++) diff |= supplied.charCodeAt(i) ^ expected.charCodeAt(i);
  return diff === 0;
}

function isEnvelope(v: unknown): v is JobEnvelope {
  if (typeof v !== "object" || v === null) return false;
  const o = v as Record<string, unknown>;
  return (
    typeof o.id === "string" &&
    typeof o.idempotencyKey === "string" &&
    typeof o.type === "string" &&
    "payload" in o &&
    typeof o.attempts === "number" &&
    typeof o.correlationId === "string" &&
    typeof o.enqueuedAt === "string"
  );
}

export type HttpServer = Bun.Server<undefined>;

export function startHttp(config: Config, runner: Runner, queue: CloudflareQueue | null): HttpServer {
  return Bun.serve({
    port: config.port,
    async fetch(req) {
      const url = new URL(req.url);
      if (req.method === "GET" && url.pathname === "/health") {
        return Response.json({ status: "ok" });
      }
      if (req.method === "GET" && url.pathname === "/ready") {
        return Response.json({ status: "ready", queueDriver: config.queueDriver });
      }
      if (req.method === "GET" && url.pathname === "/metrics") {
        return Response.json(runner.metrics);
      }
      if (req.method === "POST" && url.pathname === "/ingest") {
        if (!queue) return Response.json({ error: "ingest only for cloudflare driver" }, { status: 404 });
        if (!tokenOk(req, config.cloudflare.ingestToken)) {
          return Response.json({ error: "unauthorized" }, { status: 401 });
        }
        const raw: unknown = await req.json().catch(() => null);
        if (!Array.isArray(raw) || !raw.every(isEnvelope)) {
          return Response.json({ error: "expected JobEnvelope[]" }, { status: 400 });
        }
        const result = await queue.handleIngest(raw);
        if (result.retry.length > 0) {
          return Response.json(result, { status: 207 });
        }
        log.info("ingest batch acked", { count: result.acked.length });
        return Response.json(result, { status: 202 });
      }
      return Response.json({ error: "not found" }, { status: 404 });
    },
  });
}
