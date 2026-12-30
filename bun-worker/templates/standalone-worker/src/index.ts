import { loadConfig } from "./config";
import { startHttp } from "./http";
import { SqliteIdempotencyStore, MemoryIdempotencyStore, type IdempotencyStore } from "./lib/idempotency";
import { log } from "./lib/logger";
import { Runner } from "./lib/runner";
import { createRegistry } from "./jobs/registry";
import { makeEmailHandler, type Mailer } from "./jobs/notification";
import { InMemoryQueue } from "./queues/in-memory";
import { TencentCmqQueue } from "./queues/tencent-cmq";
import { CloudflareQueue } from "./queues/cloudflare";
import type { QueuePort } from "./queues/port";

async function main(): Promise<void> {
  const config = loadConfig();

  const store: IdempotencyStore =
    config.idempotencyDriver === "sqlite"
      ? new SqliteIdempotencyStore(config.idempotencyDbPath)
      : new MemoryIdempotencyStore();

  // Replace this stub mailer with the user-chosen provider; env-backed.
  const mailer: Mailer = {
    async send(msg) {
      throw new Error(`no mailer configured: implement src/jobs/notification.ts Mailer (to=${msg.recipient})`);
    },
  };

  const registry = createRegistry();
  registry.set("notification.email.send", makeEmailHandler(mailer, { breakerConfig: config.circuitBreaker }));

  const runner = new Runner(config, registry, store);

  let queue: QueuePort;
  let cfQueue: CloudflareQueue | null = null;
  if (config.queueDriver === "memory") {
    queue = new InMemoryQueue();
  } else if (config.queueDriver === "tencent-cmq") {
    queue = new TencentCmqQueue(config);
  } else {
    cfQueue = new CloudflareQueue(config, runner);
    queue = cfQueue;
  }

  const server = startHttp(config, runner, cfQueue);
  log.info("worker started", {
    queueDriver: config.queueDriver, port: config.port,
    concurrency: config.concurrency, jobs: [...registry.keys()],
  });

  let shuttingDown = false;
  const shutdown = async (signal: string): Promise<void> => {
    if (shuttingDown) return;
    shuttingDown = true;
    log.info("shutdown started", { signal, drainMs: config.drainMs });
    queue.stop();
    server.stop(true);
    await runner.drain(config.drainMs);
    await queue.close();
    store.close();
    log.info("shutdown complete");
    process.exit(0);
  };
  process.on("SIGTERM", () => void shutdown("SIGTERM"));
  process.on("SIGINT", () => void shutdown("SIGINT"));

  await queue.startConsumer((msg) => {
    const p = runner.handle(msg);
    runner.track(p);
    return p.then(() => {});
  });
}

main().catch((err: unknown) => {
  log.error("worker failed to start", { error: err instanceof Error ? err.message : String(err) });
  process.exit(1);
});
