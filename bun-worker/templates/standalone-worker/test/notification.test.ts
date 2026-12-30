import { describe, expect, test } from "bun:test";
import { loadConfig } from "../src/config";
import { MemoryIdempotencyStore } from "../src/lib/idempotency";
import { Runner } from "../src/lib/runner";
import { createRegistry } from "../src/jobs/registry";
import { makeEmailHandler, type Mailer } from "../src/jobs/notification";
import { InMemoryQueue } from "../src/queues/in-memory";
import { newEnvelope, type IncomingMessage, type JobEnvelope } from "../src/queues/port";

function setup(mailer: Mailer) {
  const config = loadConfig();
  const registry = createRegistry();
  registry.set("notification.email.send", makeEmailHandler(mailer));
  const runner = new Runner(config, registry, new MemoryIdempotencyStore());
  const queue = new InMemoryQueue(); // only its DLQ list is asserted on
  return { runner, queue };
}

function emailEnvelope(payloadOverrides: Record<string, unknown> = {}) {
  return newEnvelope({
    idempotencyKey: "notification.email.send:user-1:welcome",
    type: "notification.email.send",
    payload: {
      recipient: "user@example.com",
      subject: "Welcome",
      text: "hello",
      ...payloadOverrides,
    },
  });
}

/** Deterministic transport: records ack/nack/dlq instead of sleeping. */
function fakeMessage(envelope: JobEnvelope, dlq: Array<{ envelope: JobEnvelope; reason: string }>) {
  const outcome: { acked: boolean; nacked: number; dlqReason?: string } = { acked: false, nacked: 0 };
  const msg: IncomingMessage = {
    envelope,
    ack: async () => { outcome.acked = true; },
    nack: async () => { outcome.nacked++; },
    toDlq: async (reason: string) => {
      outcome.dlqReason = reason;
      dlq.push({ envelope, reason });
    },
  };
  return { msg, outcome };
}

describe("notification worker", () => {
  test("happy path: sends once and acks", async () => {
    const sent: string[] = [];
    const { runner, queue } = setup({
      async send(msg) {
        sent.push(msg.recipient);
        return { providerId: "p1" };
      },
    });
    const { msg, outcome } = fakeMessage(emailEnvelope(), queue.dlq);
    const result = await runner.handle(msg);
    expect(result).toBe("acked");
    expect(outcome.acked).toBe(true);
    expect(sent).toEqual(["user@example.com"]);
    expect(runner.metrics.succeeded).toBe(1);
  });

  test("duplicate delivery sends only once", async () => {
    let calls = 0;
    const { runner, queue } = setup({
      async send() {
        calls++;
        return { providerId: "p1" };
      },
    });
    const first = emailEnvelope();
    await runner.handle(fakeMessage(first, queue.dlq).msg);
    const duplicate = fakeMessage({ ...first, id: "other-id" }, queue.dlq);
    const result = await runner.handle(duplicate.msg);
    expect(result).toBe("acked");
    expect(duplicate.outcome.acked).toBe(true);
    expect(calls).toBe(1);
    expect(runner.metrics.duplicatesSkipped).toBe(1);
  });

  test("retryable mailer failure goes to DLQ after max attempts", async () => {
    let calls = 0;
    const { runner, queue } = setup({
      async send() {
        calls++;
        throw Object.assign(new Error("upstream 503"), { status: 503 });
      },
    });
    const { msg, outcome } = fakeMessage({ ...emailEnvelope(), attempts: 99 }, queue.dlq);
    const result = await runner.handle(msg);
    expect(result).toBe("dlq");
    expect(calls).toBe(1);
    expect(outcome.dlqReason).toBe("max-attempts-exceeded");
    expect(queue.dlq).toHaveLength(1);
  });

  test("retryable failure before max attempts nacks for retry", async () => {
    const { runner, queue } = setup({
      async send() {
        throw Object.assign(new Error("upstream 503"), { status: 503 });
      },
    });
    const { msg, outcome } = fakeMessage(emailEnvelope(), queue.dlq);
    const result = await runner.handle(msg);
    expect(result).toBe("retry");
    expect(outcome.nacked).toBe(1);
    expect(queue.dlq).toHaveLength(0);
  });

  test("invalid recipient is permanent -> DLQ, mailer never called", async () => {
    let calls = 0;
    const { runner, queue } = setup({
      async send() {
        calls++;
        return { providerId: "p1" };
      },
    });
    const { msg, outcome } = fakeMessage(emailEnvelope({ recipient: "nope" }), queue.dlq);
    const result = await runner.handle(msg);
    expect(result).toBe("dlq");
    expect(calls).toBe(0);
    expect(outcome.dlqReason).toContain("permanent");
  });
});
