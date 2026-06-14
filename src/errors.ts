/** Base class for every error thrown by this library. */
export class RedisEventQueueError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = new.target.name;
  }
}

/** Thrown when configuration is missing or invalid. */
export class ConfigurationError extends RedisEventQueueError {}

/** Thrown when a job payload cannot be serialized or deserialized. */
export class SerializationError extends RedisEventQueueError {}

/** Thrown when an operation is attempted on a closed Queue or Worker. */
export class ClosedError extends RedisEventQueueError {
  constructor(component: string) {
    super(`${component} has been closed and can no longer be used.`);
  }
}
