import { describe, it, expect } from "vitest";
import { computeBackoff, DEFAULT_BACKOFF } from "../src/backoff.ts";

describe("computeBackoff", () => {
  it("returns a constant delay for the fixed strategy", () => {
    const backoff = { type: "fixed", delay: 500 } as const;
    expect(computeBackoff(backoff, 1)).toBe(500);
    expect(computeBackoff(backoff, 5)).toBe(500);
  });

  it("doubles the delay each attempt for the exponential strategy", () => {
    const backoff = { type: "exponential", delay: 100 } as const;
    expect(computeBackoff(backoff, 1)).toBe(100);
    expect(computeBackoff(backoff, 2)).toBe(200);
    expect(computeBackoff(backoff, 3)).toBe(400);
    expect(computeBackoff(backoff, 4)).toBe(800);
  });

  it("caps the delay at maxDelay", () => {
    const backoff = {
      type: "exponential",
      delay: 1000,
      maxDelay: 3000,
    } as const;
    expect(computeBackoff(backoff, 1)).toBe(1000);
    expect(computeBackoff(backoff, 2)).toBe(2000);
    expect(computeBackoff(backoff, 3)).toBe(3000);
    expect(computeBackoff(backoff, 10)).toBe(3000);
  });

  it("clamps attemptsMade to at least 1", () => {
    const backoff = { type: "exponential", delay: 100 } as const;
    expect(computeBackoff(backoff, 0)).toBe(100);
    expect(computeBackoff(backoff, -5)).toBe(100);
  });

  it("never returns a negative delay", () => {
    const backoff = { type: "fixed", delay: -100 } as const;
    expect(computeBackoff(backoff, 1)).toBe(0);
  });

  it("falls back to maxDelay when the computed value overflows", () => {
    const backoff = {
      type: "exponential",
      delay: 1000,
      maxDelay: 60_000,
    } as const;
    expect(computeBackoff(backoff, 5000)).toBe(60_000);
  });

  it("exposes a sane default", () => {
    expect(DEFAULT_BACKOFF.type).toBe("exponential");
    expect(DEFAULT_BACKOFF.delay).toBeGreaterThan(0);
  });
});
