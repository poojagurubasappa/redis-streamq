import { describe, it, expect } from "vitest";
import { buildKeys, groupName, DEFAULT_PREFIX } from "../src/keys.ts";
import { ConfigurationError } from "../src/errors.ts";

describe("buildKeys", () => {
  it("builds keys under the default prefix", () => {
    const keys = buildKeys("emails");
    expect(keys.stream).toBe("req:emails:stream");
    expect(keys.delayed).toBe("req:emails:delayed");
    expect(keys.deadLetter).toBe("req:emails:dead");
  });

  it("honours a custom prefix", () => {
    const keys = buildKeys("emails", "myapp");
    expect(keys.stream).toBe("myapp:emails:stream");
    expect(keys.delayed).toBe("myapp:emails:delayed");
    expect(keys.deadLetter).toBe("myapp:emails:dead");
  });

  it("rejects empty names", () => {
    expect(() => buildKeys("")).toThrow(ConfigurationError);
  });

  it("rejects names with spaces", () => {
    expect(() => buildKeys("my queue")).toThrow(ConfigurationError);
  });

  it("rejects empty prefixes", () => {
    expect(() => buildKeys("emails", "")).toThrow(ConfigurationError);
  });
});

describe("groupName", () => {
  it("derives a deterministic group name", () => {
    expect(groupName("emails")).toBe("req:emails:workers");
    expect(groupName("emails", "myapp")).toBe("myapp:emails:workers");
  });
});

describe("DEFAULT_PREFIX", () => {
  it("is 'req'", () => {
    expect(DEFAULT_PREFIX).toBe("req");
  });
});
