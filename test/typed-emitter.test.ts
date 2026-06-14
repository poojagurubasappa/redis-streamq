import { describe, it, expect, vi } from "vitest";
import { TypedEmitter } from "../src/typed-emitter.ts";

interface Events extends Record<string, unknown[]> {
  ping: [n: number];
  error: [err: Error];
}

/** Exposes the protected `emit` for testing. */
class Probe extends TypedEmitter<Events> {
  fire<E extends keyof Events & string>(event: E, ...args: Events[E]): boolean {
    return this.emit(event, ...args);
  }
}

describe("TypedEmitter", () => {
  it("delivers typed events to listeners", () => {
    const probe = new Probe();
    const seen: number[] = [];
    probe.on("ping", (n) => seen.push(n));
    probe.fire("ping", 42);
    expect(seen).toEqual([42]);
  });

  it("does NOT throw when an error event has no listener", () => {
    const probe = new Probe();
    const spy = vi.spyOn(console, "error").mockImplementation(() => {});
    // Without the guard, Node's EventEmitter would throw here and crash.
    expect(() => probe.fire("error", new Error("boom"))).not.toThrow();
    expect(probe.fire("error", new Error("boom"))).toBe(false);
    expect(spy).toHaveBeenCalled();
    spy.mockRestore();
  });

  it("delivers error events when a listener is attached", () => {
    const probe = new Probe();
    const errors: Error[] = [];
    probe.on("error", (e) => errors.push(e));
    probe.fire("error", new Error("handled"));
    expect(errors).toHaveLength(1);
    expect(errors[0]?.message).toBe("handled");
  });

  it("reports listener counts and supports off()", () => {
    const probe = new Probe();
    const fn = (): void => {};
    probe.on("ping", fn);
    expect(probe.listenerCount("ping")).toBe(1);
    probe.off("ping", fn);
    expect(probe.listenerCount("ping")).toBe(0);
  });
});
