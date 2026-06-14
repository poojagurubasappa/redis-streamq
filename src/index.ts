/**
 * redis-streamq
 *
 * A small, type-safe event/job queue for Node.js backed by Redis Streams.
 *
 * @packageDocumentation
 */

export { Queue, type BulkJob } from "./queue.ts";
export { Worker, type Processor } from "./worker.ts";

export { computeBackoff, DEFAULT_BACKOFF } from "./backoff.ts";
export { buildKeys, groupName, type QueueKeys, DEFAULT_PREFIX } from "./keys.ts";

export {
  RedisEventQueueError,
  ConfigurationError,
  SerializationError,
  ClosedError,
} from "./errors.ts";

export type {
  BackoffOptions,
  BaseOptions,
  ConnectionInput,
  DeadLetter,
  Job,
  JobCounts,
  JobOptions,
  QueueOptions,
  WorkerEvents,
  WorkerOptions,
} from "./types.ts";
