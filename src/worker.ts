import { randomUUID } from "node:crypto";
import { hostname } from "node:os";

import { computeBackoff, DEFAULT_BACKOFF } from "./backoff.ts";
import { type Connection, createConnection } from "./connection.ts";
import {
  decodeEnvelope,
  encodeEnvelope,
  type Envelope,
  toJob,
} from "./envelope.ts";
import { buildKeys, groupName, type QueueKeys } from "./keys.ts";
import {
  COMPLETE_JOB,
  DEAD_LETTER_JOB,
  PROMOTE_DELAYED,
  RETRY_JOB,
} from "./scripts.ts";
import { TypedEmitter } from "./typed-emitter.ts";
import type { BackoffOptions, Job, WorkerEvents, WorkerOptions } from "./types.ts";

/**
 * A function that processes a single job. Throwing (or returning a rejected
 * promise) marks the attempt as failed and triggers retry / dead-lettering.
 */
export type Processor<T = unknown, R = unknown> = (
  job: Job<T>,
) => Promise<R> | R;

type StreamEntry = [id: string, fields: string[]];
type StreamReadReply = Array<[key: string, entries: StreamEntry[]]> | null;

const PROMOTE_INTERVAL_MS = 1000;
const PROMOTE_BATCH = 100;
const RECLAIM_BATCH = 50;

/**
 * The consumer side of a queue. Construct one (or many, across processes) to
 * pull jobs and run them through your `processor`.
 *
 * Reliability features, all enabled by default:
 * - **At-least-once delivery** via Redis Streams consumer groups (explicit ack).
 * - **Retries** with fixed or exponential **backoff**.
 * - **Dead-letter queue** once attempts are exhausted.
 * - **Stalled-job recovery**: jobs left unacknowledged by a crashed worker are
 *   reclaimed and re-processed (bounded by `maxStalledCount`).
 * - **Concurrency** control and **graceful shutdown** (in-flight jobs finish).
 *
 * @typeParam T - Job payload type.
 * @typeParam R - Processor return type.
 *
 * @example
 * ```ts
 * const worker = new Worker<{ to: string }>(
 *   "emails",
 *   async (job) => { await sendEmail(job.data.to); },
 *   { connection: "redis://localhost:6379", concurrency: 5 },
 * );
 * worker.on("completed", (job) => console.log("sent", job.id));
 * worker.on("failed", (job, err) => console.error("failed", job?.id, err));
 * ```
 */
export class Worker<T = unknown, R = unknown> extends TypedEmitter<
  WorkerEvents<T, R>
> {
  readonly name: string;
  private readonly keys: QueueKeys;
  private readonly group: string;
  private readonly consumer: string;
  private readonly connection: Connection;
  private readonly processor: Processor<T, R>;

  private readonly concurrency: number;
  private readonly blockingTimeout: number;
  private readonly stalledInterval: number;
  private readonly maxStalledCount: number;
  private readonly defaultAttempts: number;
  private readonly defaultBackoff: BackoffOptions;

  private running = false;
  private closing = false;
  private groupReady = false;

  private inFlight = 0;
  private readonly slotWaiters: Array<() => void> = [];
  private readonly inFlightJobs = new Set<Promise<void>>();
  /** Stream entry ids currently being processed, to avoid double-claiming. */
  private readonly processing = new Set<string>();
  private reclaiming = false;

  private promoteTimer: ReturnType<typeof setInterval> | null = null;
  private reclaimTimer: ReturnType<typeof setInterval> | null = null;
  private loopPromise: Promise<void> | null = null;

  constructor(
    name: string,
    processor: Processor<T, R>,
    options: WorkerOptions,
  ) {
    super();
    this.name = name;
    this.keys = buildKeys(name, options.prefix);
    this.group = groupName(name, options.prefix);
    this.consumer = `${hostname()}:${process.pid}:${randomUUID().slice(0, 8)}`;
    this.connection = createConnection(options.connection);
    this.processor = processor;

    this.concurrency = Math.max(1, options.concurrency ?? 1);
    this.blockingTimeout = Math.max(0, options.blockingTimeout ?? 5000);
    this.stalledInterval = Math.max(1000, options.stalledInterval ?? 30_000);
    this.maxStalledCount = Math.max(1, options.maxStalledCount ?? 3);
    this.defaultAttempts = Math.max(1, options.attempts ?? 3);
    this.defaultBackoff = options.backoff ?? DEFAULT_BACKOFF;

    if (options.autorun !== false) {
      // Defer so listeners attached right after construction are not missed.
      queueMicrotask(() => {
        void this.run();
      });
    }
  }

  /** Whether the worker is actively processing. */
  isRunning(): boolean {
    return this.running;
  }

  /**
   * Starts the worker. Called automatically unless `autorun: false` was set.
   * Safe to call more than once; subsequent calls are no-ops.
   */
  async run(): Promise<void> {
    if (this.running || this.closing) return;
    this.running = true;

    try {
      await this.ensureGroup();
    } catch (err) {
      this.running = false;
      this.emit("error", asError(err));
      throw err;
    }

    this.groupReady = true;
    this.emit("ready");

    this.promoteTimer = setInterval(() => {
      void this.promoteDelayed();
    }, PROMOTE_INTERVAL_MS);
    this.reclaimTimer = setInterval(() => {
      void this.reclaimStalled();
    }, this.stalledInterval);

    // Run an immediate promotion so already-due delayed jobs start fast.
    void this.promoteDelayed();

    this.loopPromise = this.mainLoop();
  }

  private async ensureGroup(): Promise<void> {
    try {
      await this.connection.command.xgroup(
        "CREATE",
        this.keys.stream,
        this.group,
        "0",
        "MKSTREAM",
      );
    } catch (err) {
      // BUSYGROUP means the group already exists, which is fine.
      if (!String((err as Error).message).includes("BUSYGROUP")) {
        throw err;
      }
    }
  }

  private async mainLoop(): Promise<void> {
    const blocking = this.connection.blocking();
    while (this.running) {
      // Reserve at least one slot (blocking) and grab any other free slots so a
      // single blocking read can pull a whole batch. Reserving up front makes
      // the concurrency limit exact even though the reclaim loop runs in
      // parallel.
      await this.acquireSlot();
      if (!this.running) {
        this.releaseSlot();
        break;
      }
      let reserved = 1;
      while (reserved < this.concurrency && this.tryAcquireSlot()) reserved += 1;

      let reply: StreamReadReply;
      try {
        reply = (await blocking.xreadgroup(
          "GROUP",
          this.group,
          this.consumer,
          "COUNT",
          reserved,
          "BLOCK",
          this.blockingTimeout,
          "STREAMS",
          this.keys.stream,
          ">",
        )) as unknown as StreamReadReply;
      } catch (err) {
        this.releaseReserved(reserved);
        if (!this.running) break;
        this.emit("error", asError(err));
        await delay(200);
        continue;
      }

      const entries = reply?.[0]?.[1] ?? [];
      let used = 0;
      for (const [id, fields] of entries) {
        this.dispatch(id, fields, false);
        used += 1;
      }
      // Hand back any slots we reserved but did not use.
      this.releaseReserved(reserved - used);
    }
  }

  /** Releases `count` previously-reserved-but-unused slots. */
  private releaseReserved(count: number): void {
    for (let i = 0; i < count; i += 1) this.releaseSlot();
  }

  /**
   * Schedules an already-reserved slot's job for processing. The slot was
   * acquired by the caller; `dispatch` only releases it when the job settles.
   * The `.catch` is essential: without it, a Redis error while ack-ing/retrying
   * would surface as an unhandled promise rejection and could crash the process.
   */
  private dispatch(id: string, fields: string[], reclaimed: boolean): void {
    this.processing.add(id);
    const promise = this.processEntry(id, fields, reclaimed)
      .catch((err) => {
        this.emit("error", asError(err));
      })
      .finally(() => {
        this.processing.delete(id);
        this.inFlightJobs.delete(promise);
        this.releaseSlot();
      });
    this.inFlightJobs.add(promise);
  }

  private async processEntry(
    id: string,
    fields: string[],
    reclaimed: boolean,
  ): Promise<void> {
    const raw = readField(fields, "data");
    const envelope = raw != null ? decodeEnvelope<T>(raw) : null;

    if (envelope == null) {
      // Unparseable / poison entry: ack + delete so it cannot block the queue.
      await this.runScript(COMPLETE_JOB, [this.keys.stream, this.group], [id]);
      this.emit(
        "error",
        new Error(`Discarded unparseable job at stream id ${id}.`),
      );
      return;
    }

    if (reclaimed) {
      const deliveries = await this.deliveryCount(id);
      if (deliveries > this.maxStalledCount) {
        const err = new Error(
          `Job exceeded maxStalledCount (${this.maxStalledCount}); likely a poison message.`,
        );
        // Force dead-letter: a repeatedly-stalled job has crashed the worker
        // (rather than thrown), so its attempt counter never advanced and the
        // normal retry path would loop forever.
        await this.failJob(id, envelope, err, { forceDeadLetter: true });
        return;
      }
    }

    const job = toJob(envelope);
    this.emit("active", job);
    try {
      const result = await this.processor(job);
      await this.runScript(COMPLETE_JOB, [this.keys.stream, this.group], [id]);
      this.emit("completed", job, result as R);
    } catch (err) {
      await this.failJob(id, envelope, asError(err));
    }
  }

  private async failJob(
    id: string,
    envelope: Envelope<T>,
    error: Error,
    opts: { forceDeadLetter?: boolean } = {},
  ): Promise<void> {
    const attemptsMade = envelope.attemptsMade + 1;
    // Fall back to worker-level defaults for jobs that were enqueued without
    // their own settings (e.g. messages injected directly into the stream).
    const maxAttempts =
      envelope.maxAttempts > 0 ? envelope.maxAttempts : this.defaultAttempts;
    const backoff = envelope.backoff ?? this.defaultBackoff;
    const job = toJob(envelope);
    this.emit("failed", job, error);

    if (!opts.forceDeadLetter && attemptsMade < maxAttempts) {
      const wait = computeBackoff(backoff, attemptsMade);
      const next: Envelope<T> = { ...envelope, attemptsMade, maxAttempts, backoff };
      await this.runScript(
        RETRY_JOB,
        [this.keys.stream, this.group, this.keys.delayed],
        [id, String(Date.now() + wait), encodeEnvelope(next)],
      );
      return;
    }

    const dead: Envelope<T> = {
      ...envelope,
      attemptsMade,
      maxAttempts,
      backoff,
      failedReason: error.message,
      deadLetteredAt: Date.now(),
    };
    await this.runScript(
      DEAD_LETTER_JOB,
      [this.keys.stream, this.group, this.keys.deadLetter],
      [id, encodeEnvelope(dead)],
    );
    this.emit("dead-lettered", toJob(dead), error);
  }

  private async promoteDelayed(): Promise<void> {
    if (!this.running) return;
    try {
      await this.runScript(
        PROMOTE_DELAYED,
        [this.keys.delayed, this.keys.stream],
        [String(Date.now()), String(PROMOTE_BATCH)],
      );
    } catch (err) {
      this.emit("error", asError(err));
    }
  }

  private async reclaimStalled(): Promise<void> {
    // Never let two reclaim passes overlap: a still-running pass may already be
    // processing entries that a new XAUTOCLAIM would otherwise claim again.
    if (!this.running || this.reclaiming) return;
    this.reclaiming = true;
    try {
      const reply = (await this.connection.command.xautoclaim(
        this.keys.stream,
        this.group,
        this.consumer,
        this.stalledInterval,
        "0",
        "COUNT",
        RECLAIM_BATCH,
      )) as unknown as [string, StreamEntry[], string[]];

      const entries = reply?.[1] ?? [];
      for (const [id, fields] of entries) {
        if (fields == null) continue; // entry was deleted from the stream
        // Skip entries this worker is already processing, so a job is never
        // handled twice concurrently within a single worker.
        if (this.processing.has(id)) continue;
        this.emit("stalled", id);
        await this.acquireSlot();
        if (!this.running) {
          this.releaseSlot();
          break;
        }
        this.dispatch(id, fields, true);
      }
    } catch (err) {
      this.emit("error", asError(err));
    } finally {
      this.reclaiming = false;
    }
  }

  /** Reads how many times a still-pending entry has been delivered. */
  private async deliveryCount(id: string): Promise<number> {
    try {
      const reply = (await this.connection.command.xpending(
        this.keys.stream,
        this.group,
        id,
        id,
        1,
      )) as unknown as Array<[string, string, number, number]>;
      const row = reply?.[0];
      return row ? Number(row[3]) : 1;
    } catch {
      return 1;
    }
  }

  private runScript(
    script: string,
    keys: string[],
    args: string[],
  ): Promise<unknown> {
    return this.connection.command.eval(
      script,
      keys.length,
      ...keys,
      ...args,
    ) as Promise<unknown>;
  }

  /**
   * Reserves a concurrency slot, blocking until one is free. The increment
   * happens synchronously with the availability check (no `await` in between),
   * so the limit holds even with the main and reclaim loops both acquiring.
   */
  private acquireSlot(): Promise<void> {
    if (this.inFlight < this.concurrency) {
      this.inFlight += 1;
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => this.slotWaiters.push(resolve));
  }

  /** Reserves a slot only if one is immediately available. */
  private tryAcquireSlot(): boolean {
    if (this.inFlight < this.concurrency) {
      this.inFlight += 1;
      return true;
    }
    return false;
  }

  private releaseSlot(): void {
    const next = this.slotWaiters.shift();
    if (next) {
      // Transfer the slot directly to a waiter; the count stays the same.
      next();
    } else {
      this.inFlight = Math.max(0, this.inFlight - 1);
    }
  }

  /**
   * Gracefully stops the worker: stops fetching new jobs, waits for in-flight
   * jobs to finish, then releases connections. Jobs still in progress are
   * allowed to complete (and ack), so no work is lost.
   */
  async close(): Promise<void> {
    if (this.closing) return;
    this.closing = true;
    this.running = false;

    if (this.promoteTimer) clearInterval(this.promoteTimer);
    if (this.reclaimTimer) clearInterval(this.reclaimTimer);
    this.promoteTimer = null;
    this.reclaimTimer = null;

    // Wake any slot waiters so the main loop can observe `running === false`.
    while (this.slotWaiters.length > 0) this.slotWaiters.shift()?.();

    // Interrupt the blocking XREADGROUP if the group was ever created.
    if (this.groupReady) {
      try {
        this.connection.blocking().disconnect();
      } catch {
        /* ignore */
      }
    }

    if (this.loopPromise) {
      await this.loopPromise.catch(() => {});
    }
    await Promise.allSettled([...this.inFlightJobs]);
    await this.connection.close();
    this.emit("closed");
  }
}

/** Reads a value from an `ioredis` flat `[field, value, field, value]` array. */
function readField(fields: string[], field: string): string | undefined {
  for (let i = 0; i < fields.length - 1; i += 2) {
    if (fields[i] === field) return fields[i + 1];
  }
  return undefined;
}

function asError(err: unknown): Error {
  return err instanceof Error ? err : new Error(String(err));
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
