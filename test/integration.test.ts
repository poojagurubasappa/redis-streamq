import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { randomUUID } from "node:crypto";

import { Queue } from "../src/queue.ts";
import { Worker } from "../src/worker.ts";
import type { Job } from "../src/types.ts";

/**
 * These tests require a real Redis. They are skipped unless REDIS_URL is set:
 *
 *   REDIS_URL=redis://localhost:6379 npm test
 */
const REDIS_URL = process.env.REDIS_URL;

function waitFor<T>(
  fn: () => T | undefined | false,
  { timeout = 10_000, interval = 25 } = {},
): Promise<T> {
  const start = Date.now();
  return new Promise<T>((resolve, reject) => {
    const tick = (): void => {
      let value: T | undefined | false;
      try {
        value = fn();
      } catch (err) {
        reject(err);
        return;
      }
      if (value) {
        resolve(value);
        return;
      }
      if (Date.now() - start > timeout) {
        reject(new Error("timed out waiting for condition"));
        return;
      }
      setTimeout(tick, interval);
    };
    tick();
  });
}

describe.skipIf(!REDIS_URL)("integration (requires REDIS_URL)", () => {
  let queueName: string;
  let queue: Queue<Record<string, unknown>>;
  let worker: Worker<Record<string, unknown>> | undefined;

  beforeEach(() => {
    queueName = `test-${randomUUID().slice(0, 8)}`;
    queue = new Queue(queueName, { connection: REDIS_URL! });
  });

  afterEach(async () => {
    if (worker) await worker.close();
    worker = undefined;
    await queue.drain({ includeDeadLetter: true });
    await queue.close();
  });

  it("delivers and processes a job", async () => {
    const processed: Job[] = [];
    worker = new Worker(
      queueName,
      (job) => {
        processed.push(job);
      },
      { connection: REDIS_URL! },
    );

    await queue.add("greet", { hello: "world" });

    const job = await waitFor(() => processed[0]);
    expect(job.name).toBe("greet");
    expect(job.data).toEqual({ hello: "world" });
  });

  it("respects delayed jobs", async () => {
    const times: number[] = [];
    const enqueuedAt = Date.now();
    worker = new Worker(
      queueName,
      () => {
        times.push(Date.now() - enqueuedAt);
      },
      { connection: REDIS_URL! },
    );

    await queue.add("later", { x: 1 }, { delay: 1500 });

    const elapsed = await waitFor(() => times[0], { timeout: 8000 });
    expect(elapsed).toBeGreaterThanOrEqual(1200);
  });

  it("retries then dead-letters after exhausting attempts", async () => {
    let attempts = 0;
    const deadLettered: Job[] = [];
    worker = new Worker(
      queueName,
      () => {
        attempts += 1;
        throw new Error("always fails");
      },
      {
        connection: REDIS_URL!,
        attempts: 3,
        backoff: { type: "fixed", delay: 200 },
      },
    );
    worker.on("dead-lettered", (job) => deadLettered.push(job));

    await queue.add("boom", { will: "fail" });

    const job = await waitFor(() => deadLettered[0], { timeout: 15_000 });
    expect(job.name).toBe("boom");
    expect(attempts).toBe(3);

    const dead = await queue.getDeadLetters();
    expect(dead.length).toBe(1);
    expect(dead[0]?.failedReason).toBe("always fails");
  });

  it("processes jobs concurrently", async () => {
    let active = 0;
    let maxActive = 0;
    const done: string[] = [];
    worker = new Worker(
      queueName,
      async (job) => {
        active += 1;
        maxActive = Math.max(maxActive, active);
        await new Promise((r) => setTimeout(r, 200));
        active -= 1;
        done.push(job.id);
      },
      { connection: REDIS_URL!, concurrency: 5 },
    );

    await queue.addBulk(
      Array.from({ length: 10 }, (_, i) => ({
        name: "task",
        data: { i },
      })),
    );

    await waitFor(() => done.length === 10, { timeout: 10_000 });
    expect(maxActive).toBeGreaterThan(1);
    // The concurrency limit must be exact, never exceeded.
    expect(maxActive).toBeLessThanOrEqual(5);
  });

  it("dead-letters a repeatedly-stalled (poison) job", async () => {
    const { Redis } = await import("ioredis");
    const raw = new Redis(REDIS_URL!, { maxRetriesPerRequest: null });
    const stream = `req:${queueName}:stream`;
    const group = `req:${queueName}:workers`;

    // Make a job pending under a "ghost" consumer that never acks it,
    // simulating a worker that crashed mid-job (delivery count = 1).
    await raw.xgroup("CREATE", stream, group, "0", "MKSTREAM");
    await queue.add("poison", { bad: true });
    await raw.xreadgroup(
      "GROUP",
      group,
      "ghost",
      "COUNT",
      1,
      "STREAMS",
      stream,
      ">",
    );

    let processorCalls = 0;
    const deadLettered: Job[] = [];
    worker = new Worker(
      queueName,
      () => {
        processorCalls += 1;
      },
      {
        connection: REDIS_URL!,
        stalledInterval: 1000,
        maxStalledCount: 1,
      },
    );
    worker.on("dead-lettered", (job) => deadLettered.push(job));

    const job = await waitFor(() => deadLettered[0], { timeout: 12_000 });
    expect(job.name).toBe("poison");
    // The poison job must be dead-lettered without ever running the processor.
    expect(processorCalls).toBe(0);

    await raw.quit();
  });

  it("reports job counts", async () => {
    await queue.add("a", {});
    await queue.add("b", {}, { delay: 60_000 });
    const counts = await queue.getCounts();
    expect(counts.waiting).toBe(1);
    expect(counts.delayed).toBe(1);
  });
});
