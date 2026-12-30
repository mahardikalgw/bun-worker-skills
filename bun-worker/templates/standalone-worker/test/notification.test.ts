import { describe, expect, test } from "bun:test";
import { loadConfig } from "../src/config";
import { MemoryIdempotencyStore } from "../src/lib/idempotency";
import { createCircuitBreaker, type CircuitBreakerConfig } from "../src/lib/circuit-breaker";
import { Runner } from "../src/lib/runner";
import { createRegistry } from "../src/jobs/registry";
import { makeEmailHandler, type EmailJobPayload, type Mailer } from "../src/jobs/notification";
import { InMemoryQueue } from "../src/queues/in-memory";
import { newEnvelope, type IncomingMessage, type JobEnvelope } from "../src/queues/port";

function setup(mailer: Mailer, breakerConfig?: CircuitBreakerConfig) {
  const config = loadConfig();
  const registry = createRegistry();
  const breaker = createCircuitBreaker("mailer-test", (msg: EmailJobPayload) => mailer.send(msg), breakerConfig);
  registry.set("notification.email.send", makeEmailHandler(mailer, { breaker, breakerConfig }));
  const runner = new Runner(config, registry, new MemoryIdempotencyStore());
  const queue = new InMemoryQueue(); // only its DLQ list is asserted on
  return { runner, queue, breaker };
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

  test("circuit breaker opens after repeated failures and fails fast as retry (not DLQ)", async () => {
    let calls = 0;
    const { runner, queue, breaker } = setup(
      {
        async send() {
          calls++;
          throw Object.assign(new Error("upstream 503"), { status: 503 });
        },
      },
      // Long resetTimeout keeps the circuit open for the test duration —
      // deterministic, no real-time sleeps.
      { timeoutMs: 10_000, resetTimeoutMs: 60_000, errorThresholdPercentage: 50, volumeThreshold: 3, rollingCountTimeoutMs: 60_000 },
    );
    for (let i = 0; i < 3; i++) {
      const result = await runner.handle(fakeMessage(emailEnvelope(), queue.dlq).msg);
      expect(result).toBe("retry");
    }
    expect(calls).toBe(3);
    expect(breaker.opened).toBe(true);
    const next = fakeMessage(emailEnvelope(), queue.dlq);
    const result = await runner.handle(next.msg);
    expect(result).toBe("retry"); // breaker rejection is retryable, never DLQ
    expect(next.outcome.dlqReason).toBeUndefined();
    expect(calls).toBe(3); // fast-fail: downstream not called while open
  });
});
