/**
 * Wire protocol for roomcast.
 *
 * This is the single source of truth for the TypeScript side and must stay in
 * sync with the Go server's `room/protocol.go`. The two encode the exact same
 * JSON envelope. The protocol is documented in the repository README.
 */

export type MsgType =
  | "join"
  | "welcome"
  | "presence_join"
  | "presence_update"
  | "presence_leave"
  | "op";

/**
 * A logical timestamp ordering CRDT operations. `counter` is a Lamport clock;
 * `actor` is a stable per-client id used as a deterministic tiebreaker. The
 * winner of two ops on the same key is `(counter, actor)`-max.
 */
export interface Timestamp {
  counter: number;
  actor: string;
}

/** A single Last-Writer-Wins map operation. `value` is omitted for deletes. */
export interface Op {
  key: string;
  value?: unknown;
  ts: Timestamp;
  deleted?: boolean;
}

/** Opaque, app-defined presence blob for one participant. */
export interface Presence {
  data: unknown;
}

/**
 * The single on-the-wire frame. Exactly one payload group is populated per
 * `type`. Field names match the Go struct's JSON tags.
 */
export interface Envelope {
  type: MsgType;
  clientId?: string;
  /** welcome: full CRDT op log to seed the local document */
  ops?: Op[];
  /** welcome: presence of everyone already in the room, keyed by client id */
  presence?: Record<string, Presence>;
  /** op: a single CRDT mutation */
  op?: Op;
  /** presence_update: the blob for `clientId` */
  data?: unknown;
}
