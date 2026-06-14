import { describe, it, expect, vi } from "vitest";
import { createConnection } from "../src/connection.ts";
import { ConfigurationError } from "../src/errors.ts";
import type { Redis } from "ioredis";

/** Builds a minimal object that quacks like an ioredis client. */
function fakeRedis(): Redis & { quit: ReturnType<typeof vi.fn> } {
  const client = {
    quit: vi.fn(async () => "OK"),
    disconnect: vi.fn(),
    duplicate: vi.fn(() => fakeRedis()),
  };
  return client as unknown as Redis & { quit: ReturnType<typeof vi.fn> };
}

describe("createConnection", () => {
  it("reuses an existing client and does not close it", async () => {
    const existing = fakeRedis();
    const conn = createConnection(existing);
    expect(conn.command).toBe(existing);

    await conn.close();
    expect(existing.quit).not.toHaveBeenCalled();
  });

  it("creates a duplicate for blocking reads and owns it", async () => {
    const existing = fakeRedis();
    const conn = createConnection(existing);

    const blocking = conn.blocking();
    expect(existing.duplicate).toHaveBeenCalledOnce();
    // Repeated calls return the same blocking client.
    expect(conn.blocking()).toBe(blocking);

    await conn.close();
    // The user's client is untouched; the owned duplicate is closed.
    expect(existing.quit).not.toHaveBeenCalled();
    expect((blocking as unknown as { quit: ReturnType<typeof vi.fn> }).quit)
      .toHaveBeenCalledOnce();
  });

  it("throws for nullish input", () => {
    expect(() => createConnection(null as never)).toThrow(ConfigurationError);
  });
});
