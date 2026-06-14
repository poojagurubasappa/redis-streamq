import type { Redis, RedisOptions } from "ioredis";

/**
 * How a connection to Redis should be established.
 *
 * - A connection string such as `redis://localhost:6379`.
 * - An {@link RedisOptions} object passed straight to `ioredis`.
 * - An already-constructed `ioredis` client. When you pass your own client the
 *   library will **not** close it for you on `close()`; you keep ownership.
 */
export type ConnectionInput = string | RedisOptions | Redis;

/** Strategy used to compute the delay before a failed job is retried. */
export interface BackoffOptions {
  /**
   * - `fixed`: always wait `delay` milliseconds.
   * - `exponential`: wait `delay * 2 ** (attemptsMade - 1)` milliseconds.
   */
  type: "fixed" | "exponential";
  /** Base delay in milliseconds. */
  delay: number;
  /** Optional ceiling applied to the computed delay, in milliseconds. */
  maxDelay?: number;
}

/** Options accepted when adding a single job to a {@link Queue}. */
export interface JobOptions {
  /** Delay before the job becomes available to workers, in milliseconds. */
  delay?: number;
  /**
   * Maximum number of times the job will be attempted before being moved to the
   * dead-letter queue. Defaults to the queue's `defaultJobOptions.attempts`.
   */
  attempts?: number;
  /** Backoff strategy applied between attempts. */
  backoff?: BackoffOptions;
  /**
   * Custom identifier. Useful for tracing. It is **not** used for
   * deduplication; Redis Streams may still deliver the same job more than once.
   */
  jobId?: string;
}

/** A job as seen by a worker's processor function. */
export interface Job<T = unknown> {
  /** Unique identifier for this job. */
  readonly id: string;
  /** Logical name/type of the job (e.g. `"send-email"`). */
  readonly name: string;
  /** The user-supplied payload. */
  readonly data: T;
  /** How many attempts have already been made (0 on the first delivery). */
  readonly attemptsMade: number;
  /** Maximum attempts allowed for this job. */
  readonly maxAttempts: number;
  /** Backoff strategy in effect for this job. */
  readonly backoff: BackoffOptions;
  /** Epoch milliseconds when the job was first created. */
  readonly timestamp: number;
}

/** Shared connection / namespacing options for {@link Queue} and {@link Worker}. */
export interface BaseOptions {
  /** Connection string, `ioredis` options, or an existing client. */
  connection: ConnectionInput;
  /**
   * Key prefix applied to every Redis key the library creates.
   * Defaults to `"req"`. Useful for isolating environments on a shared Redis.
   */
  prefix?: string;
}

/** Options for constructing a {@link Queue}. */
export interface QueueOptions extends BaseOptions {
  /** Default job options applied to every `add` unless overridden. */
  defaultJobOptions?: JobOptions;
}

/** Options for constructing a {@link Worker}. */
export interface WorkerOptions extends BaseOptions {
  /**
   * Maximum number of jobs processed concurrently by this worker.
   * Defaults to `1`.
   */
  concurrency?: number;
  /**
   * How long (ms) the blocking read waits for new jobs before looping.
   * Defaults to `5000`.
   */
  blockingTimeout?: number;
  /**
   * A job that has been delivered but not acknowledged for longer than this
   * (ms) is considered stalled and will be reclaimed for re-processing.
   * Defaults to `30000`.
   */
  stalledInterval?: number;
  /**
   * Maximum number of times a stalled job is reclaimed before being moved to
   * the dead-letter queue. Guards against poison messages that crash the
   * worker process. Defaults to `3`.
   */
  maxStalledCount?: number;
  /** Default max attempts when a job did not specify its own. Defaults to `3`. */
  attempts?: number;
  /** Default backoff strategy. Defaults to exponential with a 1s base. */
  backoff?: BackoffOptions;
  /**
   * When `false`, the worker will not start processing until you call `run()`.
   * Defaults to `true`.
   */
  autorun?: boolean;
}

/** Snapshot of how many jobs are in each state. */
export interface JobCounts {
  /** Jobs available in the stream (waiting or being processed). */
  waiting: number;
  /** Jobs scheduled for the future or pending retry. */
  delayed: number;
  /** Jobs that exhausted their attempts and were dead-lettered. */
  deadLetter: number;
}

/** A single entry stored in the dead-letter queue. */
export interface DeadLetter<T = unknown> {
  /** The job that failed. */
  job: Job<T>;
  /** The error message recorded on the final failure. */
  failedReason: string;
  /** Epoch milliseconds when the job was dead-lettered. */
  deadLetteredAt: number;
}

/** Events emitted by a {@link Worker}. */
export interface WorkerEvents<T = unknown, R = unknown> {
  /** The worker connected and the consumer group is ready. */
  ready: [];
  /** A job is about to be processed. */
  active: [job: Job<T>];
  /** A job finished successfully. */
  completed: [job: Job<T>, result: R];
  /** A job failed an attempt (may still be retried). */
  failed: [job: Job<T> | undefined, error: Error];
  /** A job exhausted its attempts and was moved to the dead-letter queue. */
  "dead-lettered": [job: Job<T>, error: Error];
  /** A stalled job was reclaimed from a crashed/slow consumer. */
  stalled: [jobId: string];
  /** A non-fatal error occurred in the worker's run loop. */
  error: [error: Error];
  /** The worker has fully stopped. */
  closed: [];
}
