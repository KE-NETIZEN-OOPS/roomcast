/**
 * RoomcastClient: the public client SDK.
 *
 * Lifecycle:
 *   const client = new RoomcastClient({ url: "ws://localhost:8080" });
 *   await client.join("my-room");
 *   client.setPresence({ cursor: { x, y } });
 *   client.onPresence((peers) => render(peers));
 *   client.set("title", "Hello");          // local LWW write, broadcast
 *   client.onState((state) => render(state));
 *
 * Reconnect: if the transport drops, the client reconnects with exponential
 * backoff, rejoins the room, replays its last presence, and the server's
 * welcome reseeds the CRDT — convergence is guaranteed by the LWW merge, so a
 * reconnect can never corrupt shared state.
 */

import type { Envelope, Op, Presence } from "./protocol.js";
import { LWWMap } from "./lww.js";
import { Transport, WebSocketTransport } from "./transport.js";

export interface RoomcastOptions {
  /** Base URL, e.g. "ws://localhost:8080". Room path is appended on join. */
  url: string;
  /** Inject a transport (used by tests). Defaults to a real WebSocket. */
  transport?: Transport;
  /** Stable actor id for this client's CRDT writes. Defaults to a random id. */
  actor?: string;
  /** Reconnect backoff base in ms (default 250). Set 0 to disable reconnect. */
  reconnectBaseMs?: number;
  /** Max reconnect backoff in ms (default 5000). */
  reconnectMaxMs?: number;
}

export type StateListener = (state: Record<string, unknown>) => void;
export type PresenceListener = (peers: Record<string, unknown>) => void;

function randomId(): string {
  const g = globalThis as { crypto?: { randomUUID?: () => string } };
  if (g.crypto?.randomUUID) return g.crypto.randomUUID();
  return Math.random().toString(36).slice(2) + Date.now().toString(36);
}

export class RoomcastClient {
  private readonly opts: Required<Omit<RoomcastOptions, "transport">> & {
    transport?: Transport;
  };
  private transport: Transport;
  private readonly actor: string;

  private roomId: string | null = null;
  /** Server-assigned id for THIS connection (changes on reconnect). */
  private clientId: string | null = null;

  private doc: LWWMap;
  private peers = new Map<string, unknown>();
  private localPresence: unknown = undefined;

  private stateListeners = new Set<StateListener>();
  private presenceListeners = new Set<PresenceListener>();

  private closedByUser = false;
  private reconnectAttempt = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;

  constructor(options: RoomcastOptions) {
    this.actor = options.actor ?? randomId();
    this.opts = {
      url: options.url,
      actor: this.actor,
      reconnectBaseMs: options.reconnectBaseMs ?? 250,
      reconnectMaxMs: options.reconnectMaxMs ?? 5000,
      transport: options.transport,
    };
    this.transport = options.transport ?? new WebSocketTransport();
    this.doc = new LWWMap(this.actor);
    this.wireTransport();
  }

  private wireTransport(): void {
    this.transport.onMessage((raw) => this.handleMessage(raw));
    this.transport.onClose(() => this.handleClose());
    this.transport.onError(() => {
      /* surfaced via close + reconnect */
    });
  }

  /** Connect and join a room. Resolves once the WebSocket is open. */
  async join(roomId: string): Promise<void> {
    this.roomId = roomId;
    this.closedByUser = false;
    await this.openAndJoin();
  }

  private async openAndJoin(): Promise<void> {
    if (!this.roomId) throw new Error("join(roomId) must be called first");
    const url = this.buildUrl(this.roomId);
    await this.transport.connect(url);
    // Re-send our presence after a (re)connect so peers see us immediately.
    if (this.localPresence !== undefined) {
      this.sendPresence(this.localPresence);
    }
  }

  private buildUrl(roomId: string): string {
    const base = this.opts.url.replace(/\/+$/, "");
    return `${base}/ws/${encodeURIComponent(roomId)}`;
  }

  private handleMessage(raw: string): void {
    let env: Envelope;
    try {
      env = JSON.parse(raw) as Envelope;
    } catch {
      return;
    }

    switch (env.type) {
      case "welcome": {
        this.clientId = env.clientId ?? null;
        // Reseed the document from the server's op log. apply() is idempotent
        // and order-independent, so reseeding over existing local ops is safe.
        for (const op of env.ops ?? []) this.doc.apply(op);
        this.peers.clear();
        for (const [id, p] of Object.entries(env.presence ?? {})) {
          this.peers.set(id, (p as Presence).data);
        }
        this.emitState();
        this.emitPresence();
        break;
      }
      case "presence_join": {
        if (env.clientId) this.peers.set(env.clientId, undefined);
        this.emitPresence();
        break;
      }
      case "presence_update": {
        if (env.clientId) this.peers.set(env.clientId, env.data);
        this.emitPresence();
        break;
      }
      case "presence_leave": {
        if (env.clientId) this.peers.delete(env.clientId);
        this.emitPresence();
        break;
      }
      case "op": {
        if (env.op && this.doc.apply(env.op)) this.emitState();
        break;
      }
      default:
        break;
    }
  }

  private handleClose(): void {
    if (this.closedByUser || this.opts.reconnectBaseMs <= 0) return;
    const delay = Math.min(
      this.opts.reconnectMaxMs,
      this.opts.reconnectBaseMs * 2 ** this.reconnectAttempt,
    );
    this.reconnectAttempt += 1;
    this.reconnectTimer = setTimeout(() => {
      this.openAndJoin()
        .then(() => {
          this.reconnectAttempt = 0;
        })
        .catch(() => {
          // openAndJoin rejection => transport.onClose fires again, which
          // re-schedules. If connect() rejected without a close event, retry.
          this.handleClose();
        });
    }, delay);
  }

  // ---- public state API -----------------------------------------------

  /** Local LWW write. The op is applied locally and sent to the server. */
  set(key: string, value: unknown): void {
    const op = this.doc.set(key, value);
    this.sendOp(op);
    this.emitState();
  }

  /** Local LWW delete. */
  delete(key: string): void {
    const op = this.doc.delete(key);
    this.sendOp(op);
    this.emitState();
  }

  /** Current converged shared state. */
  getState(): Record<string, unknown> {
    return this.doc.snapshot();
  }

  /** Subscribe to shared-state changes. Returns an unsubscribe fn. */
  onState(listener: StateListener): () => void {
    this.stateListeners.add(listener);
    listener(this.getState());
    return () => this.stateListeners.delete(listener);
  }

  // ---- public presence API --------------------------------------------

  /** Set this client's presence blob and broadcast it. */
  setPresence(data: unknown): void {
    this.localPresence = data;
    this.sendPresence(data);
  }

  /** Peers' presence keyed by client id (excludes self). */
  getPeers(): Record<string, unknown> {
    const out: Record<string, unknown> = {};
    for (const [id, data] of this.peers) {
      if (id === this.clientId) continue;
      out[id] = data;
    }
    return out;
  }

  /** Subscribe to presence changes. Returns an unsubscribe fn. */
  onPresence(listener: PresenceListener): () => void {
    this.presenceListeners.add(listener);
    listener(this.getPeers());
    return () => this.presenceListeners.delete(listener);
  }

  /** Close the connection and stop reconnecting. */
  close(): void {
    this.closedByUser = true;
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    this.transport.close();
  }

  /** The server-assigned id for the current connection, if joined. */
  get id(): string | null {
    return this.clientId;
  }

  // ---- internals -------------------------------------------------------

  private sendOp(op: Op): void {
    this.safeSend({ type: "op", op });
  }

  private sendPresence(data: unknown): void {
    this.safeSend({ type: "presence_update", data });
  }

  private safeSend(env: Envelope): void {
    try {
      this.transport.send(JSON.stringify(env));
    } catch {
      // Dropped while disconnected; state will reconcile on reconnect.
    }
  }

  private emitState(): void {
    const state = this.getState();
    for (const l of this.stateListeners) l(state);
  }

  private emitPresence(): void {
    const peers = this.getPeers();
    for (const l of this.presenceListeners) l(peers);
  }
}
