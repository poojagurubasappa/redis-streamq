import { SerializationError } from "./errors.ts";
import type { BackoffOptions, Job } from "./types.ts";

/**
 * The on-the-wire representation of a job. This is what we actually JSON-encode
 * and store in Redis (in the stream, the delayed sorted set, and the DLQ).
 */
export interface Envelope<T = unknown> {
  id: string;
  name: string;
  data: T;
  attemptsMade: number;
  maxAttempts: number;
  backoff: BackoffOptions;
  timestamp: number;
  /** Only present on dead-letter entries. */
  failedReason?: string;
  /** Only present on dead-letter entries. */
  deadLetteredAt?: number;
}

/** Serializes an envelope to a JSON string for storage in Redis. */
export function encodeEnvelope<T>(envelope: Envelope<T>): string {
  try {
    return JSON.stringify(envelope);
  } catch (cause) {
    throw new SerializationError(
      `Failed to serialize job "${envelope.name}" (${envelope.id}). ` +
        "Job data must be JSON-serializable.",
      { cause },
    );
  }
}

/**
 * Parses an envelope previously produced by {@link encodeEnvelope}.
 *
 * Returns `null` for malformed input rather than throwing, so a single corrupt
 * entry cannot stall an entire batch. Callers decide how to handle `null`.
 */
export function decodeEnvelope<T = unknown>(raw: string): Envelope<T> | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return null;
  }
  if (
    parsed == null ||
    typeof parsed !== "object" ||
    typeof (parsed as Envelope).id !== "string" ||
    typeof (parsed as Envelope).name !== "string"
  ) {
    return null;
  }
  return parsed as Envelope<T>;
}

/** Projects an internal envelope down to the public {@link Job} shape. */
export function toJob<T>(envelope: Envelope<T>): Job<T> {
  return {
    id: envelope.id,
    name: envelope.name,
    data: envelope.data,
    attemptsMade: envelope.attemptsMade,
    maxAttempts: envelope.maxAttempts,
    backoff: envelope.backoff,
    timestamp: envelope.timestamp,
  };
}
