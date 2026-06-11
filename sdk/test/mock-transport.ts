/**
 * In-memory mock transport plus a tiny fake server, for fully offline tests.
 *
 * `MockTransport` implements the `Transport` interface without any real
 * socket. `MockServer` plays the role of the Go hub for a set of connected
 * mock transports: it assigns client ids, sends welcomes, and fans out
 * presence/ops with the same semantics as the real server — enough to test
 * the client's join, presence, CRDT convergence and reconnect logic.
 */

import type { Transport } from "../src/transport.js";
import type { Envelope, Op } from "../src/protocol.js";
import { LWWMap } from "../src/lww.js";

export class MockTransport implements Transport {
  msgHandler: (data: string) => void = () => {};
  closeHandler: () => void = () => {};
  errorHandler: (err: unknown) => void = () => {};

  connected = false;
  sent: Envelope[] = [];
  server: MockServer | null = null;
  clientId: string | null = null;

  /** When true, the next connect() rejects (to simulate a failed dial). */
  failNextConnect = false;

  constructor(server?: MockServer) {
    this.server = server ?? null;
  }

  async connect(url: string): Promise<void> {
    if (this.failNextConnect) {
      this.failNextConnect = false;
      throw new Error("mock connect failed");
    }
    this.connected = true;
    this.server?.attach(this, url);
  }

  send(data: string): void {
    if (!this.connected) throw new Error("not connected");
    const env = JSON.parse(data) as Envelope;
    this.sent.push(env);
    this.server?.onClientMessage(this, env);
  }

  close(): void {
    if (!this.connected) return;
    this.connected = false;
    this.server?.detach(this);
    this.closeHandler();
  }

  onMessage(handler: (data: string) => void): void {
    this.msgHandler = handler;
  }
  onClose(handler: () => void): void {
    this.closeHandler = handler;
  }
  onError(handler: (err: unknown) => void): void {
    this.errorHandler = handler;
  }

  /** Deliver a frame from the server to the client. */
  deliver(env: Envelope): void {
    this.msgHandler(JSON.stringify(env));
  }

  /** Simulate an unexpected drop (server-side close, network blip). */
  drop(): void {
    this.connected = false;
    this.server?.detach(this);
    this.closeHandler();
  }
}

let counter = 0;

/** A minimal stand-in for the roomcast hub, single room per server. */
export class MockServer {
  private clients = new Map<string, MockTransport>();
  private presence = new Map<string, unknown>();
  private doc = new LWWMap("mock-server");

  attach(t: MockTransport, _url: string): void {
    const id = `srv-${++counter}`;
    t.clientId = id;
    this.clients.set(id, t);

    const presenceObj: Record<string, { data: unknown }> = {};
    for (const [pid, data] of this.presence) presenceObj[pid] = { data };

    t.deliver({
      type: "welcome",
      clientId: id,
      ops: this.opsFromDoc(),
      presence: presenceObj,
    });

    this.broadcast({ type: "presence_join", clientId: id }, id);
  }

  detach(t: MockTransport): void {
    if (!t.clientId) return;
    const id = t.clientId;
    this.clients.delete(id);
    this.presence.delete(id);
    this.broadcast({ type: "presence_leave", clientId: id }, id);
  }

  onClientMessage(t: MockTransport, env: Envelope): void {
    const id = t.clientId;
    if (!id) return;
    if (env.type === "presence_update") {
      this.presence.set(id, env.data);
      this.broadcast({ type: "presence_update", clientId: id, data: env.data }, id);
    } else if (env.type === "op" && env.op) {
      if (this.doc.apply(env.op)) {
        this.broadcast({ type: "op", op: env.op }, id);
      }
    }
  }

  private broadcast(env: Envelope, excludeId: string): void {
    for (const [id, t] of this.clients) {
      if (id === excludeId) continue;
      t.deliver(env);
    }
  }

  private opsFromDoc(): Op[] {
    // Reconstruct ops from snapshot for the welcome. The mock doesn't expose
    // an op log, so we synthesize sets from the current snapshot (sufficient
    // for the late-joiner state test).
    const snap = this.doc.snapshot();
    const ops: Op[] = [];
    let c = 1;
    for (const [key, value] of Object.entries(snap)) {
      ops.push({ key, value, ts: { counter: c++, actor: "mock-server" } });
    }
    return ops;
  }
}
