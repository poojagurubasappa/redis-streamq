import { Redis } from "ioredis";

import { ConfigurationError } from "./errors.ts";
import type { ConnectionInput } from "./types.ts";

/**
 * Sensible defaults for queue usage:
 * - `maxRetriesPerRequest: null` is required for blocking commands (XREADGROUP
 *   with BLOCK) used by workers, and is harmless for producers.
 * - An exponential `retryStrategy` capped at 2s keeps reconnect storms in check.
 */
const DEFAULT_REDIS_OPTIONS = {
  maxRetriesPerRequest: null as null,
  enableReadyCheck: true,
  retryStrategy(times: number): number {
    return Math.min(times * 200, 2000);
  },
};

function isRedisInstance(value: ConnectionInput): value is Redis {
  return (
    typeof value === "object" &&
    value !== null &&
    typeof (value as Redis).duplicate === "function" &&
    typeof (value as Redis).quit === "function"
  );
}

/**
 * A managed pair of Redis clients plus ownership metadata.
 *
 * Workers need a dedicated connection for blocking reads, because a blocking
 * command monopolizes its connection. The `command` client is used for all
 * non-blocking operations.
 */
export interface Connection {
  /** Client used for ordinary (non-blocking) commands. */
  readonly command: Redis;
  /** Lazily-created client used for blocking reads. */
  blocking(): Redis;
  /** Closes any clients this Connection owns. User-supplied clients are left open. */
  close(): Promise<void>;
}

/**
 * Normalizes a {@link ConnectionInput} into a managed {@link Connection}.
 *
 * If you pass an existing `ioredis` client we reuse it and never close it; if
 * you pass a string or options object we create and own the client(s).
 */
export function createConnection(input: ConnectionInput): Connection {
  if (input == null) {
    throw new ConfigurationError("A Redis connection is required.");
  }

  let command: Redis;
  const owned: Redis[] = [];

  if (isRedisInstance(input)) {
    command = input;
  } else if (typeof input === "string") {
    command = new Redis(input, DEFAULT_REDIS_OPTIONS);
    owned.push(command);
  } else if (typeof input === "object") {
    command = new Redis({ ...DEFAULT_REDIS_OPTIONS, ...input });
    owned.push(command);
  } else {
    throw new ConfigurationError(
      "Invalid connection: expected a URL string, RedisOptions, or a Redis client.",
    );
  }

  let blockingClient: Redis | null = null;

  return {
    command,
    blocking(): Redis {
      if (blockingClient == null) {
        blockingClient = command.duplicate({ maxRetriesPerRequest: null });
        owned.push(blockingClient);
      }
      return blockingClient;
    },
    async close(): Promise<void> {
      await Promise.all(
        owned.map(async (client) => {
          try {
            await client.quit();
          } catch {
            client.disconnect();
          }
        }),
      );
    },
  };
}
