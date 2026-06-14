import { randomUUID } from "node:crypto";

import { DEFAULT_BACKOFF } from "./backoff.ts";
import { type Connection, createConnection } from "./connection.ts";
import { decodeEnvelope, encodeEnvelope, type Envelope, toJob } from "./envelope.ts";
import { ClosedError } from "./errors.ts";
import { buildKeys, type QueueKeys } from "./keys.ts";
import type {
  BackoffOptions,
  DeadLetter,
  Job,
  JobCounts,
  JobOptions,
  QueueOptions,
} from "./types.ts";

/** Input shape for {@link Queue.addBulk}. */
export interface BulkJob<T> {
  name: string;
  data: T;
  opts?: JobOptions;
}

/**
 * The producer side of a queue. Use it to publish jobs; create a {@link Worker}
 * to consume them. A single `Queue` instance is cheap and safe to share across
 * your application.
 *
 * @typeParam T - Type of the job payload this queue carries.
 *
 * @example
 * ```ts
 * const queue = new Queue<{ to: string }>("emails", {
 *   connection: "redis://localhost:6379",
 * });
 * await queue.add("welcome", { to: "user@example.com" });
 * ```
 */
export class Queue<T = unknown> {
  readonly name: string;
  private readonly keys: QueueKeys;
  private readonly connection: Connection;
  private readonly defaults: JobOptions;
  private closed = false;

  constructor(name: string, options: QueueOptions) {
    this.name = name;
    this.keys = buildKeys(name, options.prefix);
    this.connection = createConnection(options.connection);
    this.defaults = options.defaultJobOptions ?? {};
  }

  private get redis() {
    if (this.closed) throw new ClosedError("Queue");
    return this.connection.command;
  }

  private buildEnvelope(name: string, data: T, opts: JobOptions): Envelope<T> {
    const attempts = opts.attempts ?? this.defaults.attempts ?? 3;
    const backoff: BackoffOptions =
      opts.backoff ?? this.defaults.backoff ?? DEFAULT_BACKOFF;
    return {
      id: opts.jobId ?? randomUUID(),
      name,
      data,
      attemptsMade: 0,
      maxAttempts: Math.max(1, attempts),
      backoff,
      timestamp: Date.now(),
    };
  }

  /**
   * Adds a single job to the queue.
   *
   * @param name - Logical job name (e.g. `"send-email"`); surfaced as `job.name`.
   * @param data - The JSON-serializable payload.
   * @param opts - Per-job overrides (delay, attempts, backoff, jobId).
   * @returns The created {@link Job}.
   */
  async add(name: string, data: T, opts: JobOptions = {}): Promise<Job<T>> {
    const merged: JobOptions = { ...this.defaults, ...opts };
    const envelope = this.buildEnvelope(name, data, merged);
    const payload = encodeEnvelope(envelope);
    const delay = merged.delay ?? 0;

    if (delay > 0) {
      await this.redis.zadd(this.keys.delayed, Date.now() + delay, payload);
    } else {
      await this.redis.xadd(this.keys.stream, "*", "data", payload);
    }
    return toJob(envelope);
  }

  /**
   * Adds many jobs in a single round-trip using a pipeline.
   * Far more efficient than awaiting `add` in a loop.
   */
  async addBulk(jobs: ReadonlyArray<BulkJob<T>>): Promise<Job<T>[]> {
    if (jobs.length === 0) return [];
    const pipeline = this.redis.pipeline();
    const created: Job<T>[] = [];
    const now = Date.now();

    for (const { name, data, opts = {} } of jobs) {
      const merged: JobOptions = { ...this.defaults, ...opts };
      const envelope = this.buildEnvelope(name, data, merged);
      const payload = encodeEnvelope(envelope);
      const delay = merged.delay ?? 0;
      if (delay > 0) {
        pipeline.zadd(this.keys.delayed, now + delay, payload);
      } else {
        pipeline.xadd(this.keys.stream, "*", "data", payload);
      }
      created.push(toJob(envelope));
    }

    await pipeline.exec();
    return created;
  }

  /** Number of jobs in the stream (waiting or in-flight). */
  async getWaitingCount(): Promise<number> {
    return this.redis.xlen(this.keys.stream);
  }

  /** Number of jobs scheduled for the future or awaiting retry. */
  async getDelayedCount(): Promise<number> {
    return this.redis.zcard(this.keys.delayed);
  }

  /** Number of jobs that exhausted their attempts. */
  async getDeadLetterCount(): Promise<number> {
    return this.redis.xlen(this.keys.deadLetter);
  }

  /** A snapshot of all job counts in one call. */
  async getCounts(): Promise<JobCounts> {
    const [waiting, delayed, deadLetter] = await Promise.all([
      this.getWaitingCount(),
      this.getDelayedCount(),
      this.getDeadLetterCount(),
    ]);
    return { waiting, delayed, deadLetter };
  }

  /**
   * Reads entries from the dead-letter queue for inspection or manual replay.
   * Does not remove them; use {@link Queue.retryDeadLetter} to requeue.
   *
   * @param count - Maximum number of entries to return (default 100).
   */
  async getDeadLetters(count = 100): Promise<DeadLetter<T>[]> {
    const rows = (await this.redis.xrange(
      this.keys.deadLetter,
      "-",
      "+",
      "COUNT",
      count,
    )) as unknown as Array<[string, string[]]>;

    const result: DeadLetter<T>[] = [];
    for (const [, fields] of rows) {
      const raw = readField(fields, "data");
      if (raw == null) continue;
      const envelope = decodeEnvelope<T>(raw);
      if (envelope == null) continue;
      result.push({
        job: toJob(envelope),
        failedReason: envelope.failedReason ?? "unknown",
        deadLetteredAt: envelope.deadLetteredAt ?? 0,
      });
    }
    return result;
  }

  /**
   * Moves every job currently in the dead-letter queue back into the main
   * stream for another round of processing (attempt counters reset).
   *
   * @returns The number of jobs requeued.
   */
  async retryDeadLetter(): Promise<number> {
    let requeued = 0;
    // Process in pages so a huge DLQ doesn't blow up memory.
    for (;;) {
      const rows = (await this.redis.xrange(
        this.keys.deadLetter,
        "-",
        "+",
        "COUNT",
        100,
      )) as unknown as Array<[string, string[]]>;
      if (rows.length === 0) break;

      const pipeline = this.redis.pipeline();
      for (const [id, fields] of rows) {
        const raw = readField(fields, "data");
        if (raw != null) {
          const envelope = decodeEnvelope<T>(raw);
          if (envelope != null) {
            const reset: Envelope<T> = {
              ...envelope,
              attemptsMade: 0,
            };
            delete reset.failedReason;
            delete reset.deadLetteredAt;
            pipeline.xadd(this.keys.stream, "*", "data", encodeEnvelope(reset));
            requeued += 1;
          }
        }
        pipeline.xdel(this.keys.deadLetter, id);
      }
      await pipeline.exec();
      if (rows.length < 100) break;
    }
    return requeued;
  }

  /**
   * Removes all waiting and delayed jobs.
   *
   * @param opts.includeDeadLetter - Also clear the dead-letter queue (default false).
   */
  async drain(opts: { includeDeadLetter?: boolean } = {}): Promise<void> {
    const keysToDelete = [this.keys.stream, this.keys.delayed];
    if (opts.includeDeadLetter) keysToDelete.push(this.keys.deadLetter);
    await this.redis.del(...keysToDelete);
  }

  /**
   * Releases the underlying connection. If you supplied your own `ioredis`
   * client it is left open; otherwise the client created for you is closed.
   */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    await this.connection.close();
  }
}

/** Reads a value from an `ioredis` flat `[field, value, field, value]` array. */
function readField(fields: string[], field: string): string | undefined {
  for (let i = 0; i < fields.length - 1; i += 2) {
    if (fields[i] === field) return fields[i + 1];
  }
  return undefined;
}
