/**
 * Transport abstraction.
 *
 * The client never talks to `WebSocket` directly; it talks to a `Transport`.
 * This keeps the reconnect/state logic fully unit-testable with an in-memory
 * mock (see `test/mock-transport.ts`) — no real sockets, no network. The
 * default `WebSocketTransport` is a thin adapter over the platform WebSocket.
 */

export interface Transport {
  /** Open the connection to `url`. Resolves once open (or rejects on error). */
  connect(url: string): Promise<void>;
  /** Send a single JSON-serializable frame. */
  send(data: string): void;
  /** Close the connection; should trigger `onClose`. */
  close(): void;
  /** Called with each inbound text frame. */
  onMessage(handler: (data: string) => void): void;
  /** Called when the connection closes (cleanly or not). */
  onClose(handler: () => void): void;
  /** Called on a transport-level error. */
  onError(handler: (err: unknown) => void): void;
}

/** Minimal structural type for a WebSocket so we don't depend on lib.dom. */
interface WebSocketLike {
  send(data: string): void;
  close(): void;
  onopen: ((ev: unknown) => void) | null;
  onmessage: ((ev: { data: unknown }) => void) | null;
  onclose: ((ev: unknown) => void) | null;
  onerror: ((ev: unknown) => void) | null;
}

type WebSocketCtor = new (url: string) => WebSocketLike;

/** Real WebSocket transport. Pass a custom ctor for non-browser runtimes. */
export class WebSocketTransport implements Transport {
  private ws: WebSocketLike | null = null;
  private readonly ctor: WebSocketCtor;
  private msgHandler: (data: string) => void = () => {};
  private closeHandler: () => void = () => {};
  private errorHandler: (err: unknown) => void = () => {};

  constructor(ctor?: WebSocketCtor) {
    const fallback = (globalThis as { WebSocket?: WebSocketCtor }).WebSocket;
    const resolved = ctor ?? fallback;
    if (!resolved) {
      throw new Error(
        "No WebSocket implementation available; pass one to WebSocketTransport",
      );
    }
    this.ctor = resolved;
  }

  connect(url: string): Promise<void> {
    return new Promise((resolve, reject) => {
      const ws = new this.ctor(url);
      this.ws = ws;
      ws.onopen = () => resolve();
      ws.onmessage = (ev) => {
        if (typeof ev.data === "string") this.msgHandler(ev.data);
      };
      ws.onclose = () => this.closeHandler();
      ws.onerror = (err) => {
        this.errorHandler(err);
        reject(err);
      };
    });
  }

  send(data: string): void {
    this.ws?.send(data);
  }

  close(): void {
    this.ws?.close();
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
}
