import { ConfigurationError } from "./errors.ts";

const DEFAULT_PREFIX = "req";

/**
 * Computes the set of Redis keys used by a queue. All keys are derived from a
 * single `{prefix}:{name}` base so that everything for one queue can be found,
 * inspected, or deleted with a single glob.
 */
export interface QueueKeys {
  /** The stream that holds ready-to-process jobs. */
  readonly stream: string;
  /** The sorted set holding delayed / scheduled / retrying jobs. */
  readonly delayed: string;
  /** The stream holding dead-lettered jobs. */
  readonly deadLetter: string;
}

function assertNamePart(value: string, label: string): void {
  if (typeof value !== "string" || value.length === 0) {
    throw new ConfigurationError(`${label} must be a non-empty string.`);
  }
  if (value.includes(" ")) {
    throw new ConfigurationError(`${label} must not contain spaces.`);
  }
}

/** Builds the {@link QueueKeys} for a queue `name` under an optional `prefix`. */
export function buildKeys(name: string, prefix = DEFAULT_PREFIX): QueueKeys {
  assertNamePart(name, "Queue name");
  assertNamePart(prefix, "prefix");
  const base = `${prefix}:${name}`;
  return {
    stream: `${base}:stream`,
    delayed: `${base}:delayed`,
    deadLetter: `${base}:dead`,
  };
}

/** The consumer group name shared by all workers on a queue. */
export function groupName(name: string, prefix = DEFAULT_PREFIX): string {
  assertNamePart(name, "Queue name");
  return `${prefix}:${name}:workers`;
}

export { DEFAULT_PREFIX };
