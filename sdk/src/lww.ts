/**
 * Client-side Last-Writer-Wins map CRDT.
 *
 * This mirrors the Go implementation in `crdt/lww.go`: the same total order
 * over `(counter, actor)` timestamps, the same tombstone handling. Because
 * both sides implement the identical merge rule, a client and the server (and
 * any number of other clients) converge to byte-identical state regardless of
 * the order in which ops arrive.
 */

import type { Op, Timestamp } from "./protocol.js";

/** Returns true if `a` should win over `b` under the total order. */
export function tsAfter(a: Timestamp, b: Timestamp): boolean {
  if (a.counter !== b.counter) return a.counter > b.counter;
  return a.actor > b.actor;
}

interface Register {
  value: unknown;
  ts: Timestamp;
  deleted: boolean;
}

export class LWWMap {
  private readonly actor: string;
  private clock = 0;
  private readonly data = new Map<string, Register>();

  constructor(actor: string) {
    this.actor = actor;
  }

  private tick(observed: number): Timestamp {
    if (observed > this.clock) this.clock = observed;
    this.clock += 1;
    return { counter: this.clock, actor: this.actor };
  }

  /** Local write. Returns the Op to broadcast to the server. */
  set(key: string, value: unknown): Op {
    const ts = this.tick(0);
    this.data.set(key, { value, ts, deleted: false });
    return { key, value, ts };
  }

  /** Local delete (tombstone). Returns the Op to broadcast. */
  delete(key: string): Op {
    const ts = this.tick(0);
    this.data.set(key, { value: undefined, ts, deleted: true });
    return { key, ts, deleted: true };
  }

  /**
   * Merge a remote Op. Returns true if it changed local state. Stale and
   * duplicate ops are ignored, making this idempotent. Also advances the
   * local Lamport clock past the incoming timestamp.
   */
  apply(op: Op): boolean {
    if (op.ts.counter > this.clock) this.clock = op.ts.counter;
    const cur = this.data.get(op.key);
    if (cur && !tsAfter(op.ts, cur.ts)) return false;
    this.data.set(op.key, {
      value: op.value,
      ts: op.ts,
      deleted: op.deleted ?? false,
    });
    return true;
  }

  /** Current value for key, or undefined if absent/tombstoned. */
  get(key: string): unknown {
    const r = this.data.get(key);
    if (!r || r.deleted) return undefined;
    return r.value;
  }

  /** Live key/value pairs as a plain object (tombstones excluded). */
  snapshot(): Record<string, unknown> {
    const out: Record<string, unknown> = {};
    for (const [k, r] of this.data) {
      if (!r.deleted) out[k] = r.value;
    }
    return out;
  }
}
