import { describe, it, expect } from "vitest";
import {
  decodeEnvelope,
  encodeEnvelope,
  type Envelope,
  toJob,
} from "../src/envelope.ts";
import { SerializationError } from "../src/errors.ts";

function makeEnvelope(): Envelope<{ hello: string }> {
  return {
    id: "job-1",
    name: "greet",
    data: { hello: "world" },
    attemptsMade: 0,
    maxAttempts: 3,
    backoff: { type: "exponential", delay: 1000 },
    timestamp: 1700000000000,
  };
}

describe("encode/decode envelope", () => {
  it("round-trips an envelope", () => {
    const env = makeEnvelope();
    const decoded = decodeEnvelope<{ hello: string }>(encodeEnvelope(env));
    expect(decoded).toEqual(env);
  });

  it("returns null for malformed JSON", () => {
    expect(decodeEnvelope("not json")).toBeNull();
  });

  it("returns null when required fields are missing", () => {
    expect(decodeEnvelope(JSON.stringify({ foo: "bar" }))).toBeNull();
    expect(decodeEnvelope(JSON.stringify({ id: 1, name: "x" }))).toBeNull();
    expect(decodeEnvelope("null")).toBeNull();
  });

  it("throws a SerializationError for non-serializable data", () => {
    const env = makeEnvelope() as unknown as Envelope<unknown>;
    const circular: Record<string, unknown> = {};
    circular.self = circular;
    env.data = circular;
    expect(() => encodeEnvelope(env)).toThrow(SerializationError);
  });
});

describe("toJob", () => {
  it("projects an envelope to the public Job shape", () => {
    const env = makeEnvelope();
    const job = toJob(env);
    expect(job).toEqual({
      id: env.id,
      name: env.name,
      data: env.data,
      attemptsMade: env.attemptsMade,
      maxAttempts: env.maxAttempts,
      backoff: env.backoff,
      timestamp: env.timestamp,
    });
  });

  it("does not leak dead-letter-only fields", () => {
    const env = { ...makeEnvelope(), failedReason: "boom", deadLetteredAt: 1 };
    const job = toJob(env) as unknown as Record<string, unknown>;
    expect(job.failedReason).toBeUndefined();
    expect(job.deadLetteredAt).toBeUndefined();
  });
});
