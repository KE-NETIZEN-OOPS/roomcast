import { describe, it, expect } from "vitest";
import { LWWMap, tsAfter } from "../src/lww.js";
import type { Op } from "../src/protocol.js";

describe("LWWMap", () => {
  it("set/get round-trips", () => {
    const m = new LWWMap("a");
    m.set("x", 42);
    expect(m.get("x")).toBe(42);
  });

  it("delete tombstones the key", () => {
    const m = new LWWMap("a");
    m.set("x", "v");
    m.delete("x");
    expect(m.get("x")).toBeUndefined();
    expect(m.snapshot()).toEqual({});
  });

  it("timestamp total order: counter then actor", () => {
    expect(tsAfter({ counter: 2, actor: "a" }, { counter: 1, actor: "z" })).toBe(true);
    expect(tsAfter({ counter: 1, actor: "b" }, { counter: 1, actor: "a" })).toBe(true);
    expect(tsAfter({ counter: 1, actor: "a" }, { counter: 1, actor: "a" })).toBe(false);
  });

  it("apply is idempotent", () => {
    const src = new LWWMap("a");
    const op = src.set("k", 1);
    const dst = new LWWMap("b");
    expect(dst.apply(op)).toBe(true);
    expect(dst.apply(op)).toBe(false);
    expect(dst.apply(op)).toBe(false);
    expect(dst.get("k")).toBe(1);
  });

  it("stale op is rejected", () => {
    const m = new LWWMap("a");
    const newer = m.set("k", "new");
    const stale: Op = { key: "k", value: "old", ts: { counter: newer.ts.counter - 1, actor: "z" } };
    expect(m.apply(stale)).toBe(false);
    expect(m.get("k")).toBe("new");
  });

  it("converges under reordered ops (matches Go semantics)", () => {
    // Generate ops from three actors writing overlapping keys.
    const ops: Op[] = [];
    for (const actor of ["a", "b", "c"]) {
      const src = new LWWMap(actor);
      for (let i = 0; i < 15; i++) {
        ops.push(src.set(`key-${i % 5}`, `${actor}-${i}`));
        if (i % 4 === 0) ops.push(src.delete(`key-${i % 5}`));
      }
    }

    // Reference: sorted canonical order.
    const reference = new LWWMap("ref");
    const canonical = [...ops].sort((x, y) =>
      x.ts.counter !== y.ts.counter
        ? x.ts.counter - y.ts.counter
        : x.ts.actor.localeCompare(y.ts.actor),
    );
    for (const op of canonical) reference.apply(op);
    const want = reference.snapshot();

    // 50 shuffles with injected duplicates must all converge.
    for (let trial = 0; trial < 50; trial++) {
      const shuffled = [...ops, ...ops.slice(0, 10)];
      for (let i = shuffled.length - 1; i > 0; i--) {
        const j = Math.floor(Math.random() * (i + 1));
        [shuffled[i], shuffled[j]] = [shuffled[j]!, shuffled[i]!];
      }
      const replica = new LWWMap(`r${trial}`);
      for (const op of shuffled) replica.apply(op);
      expect(replica.snapshot()).toEqual(want);
    }
  });
});
