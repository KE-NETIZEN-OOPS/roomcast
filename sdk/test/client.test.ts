import { describe, it, expect, vi } from "vitest";
import { RoomcastClient } from "../src/client.js";
import { MockTransport, MockServer } from "./mock-transport.js";

function tick(): Promise<void> {
  return new Promise((r) => setTimeout(r, 0));
}

describe("RoomcastClient", () => {
  it("join receives a welcome and assigns a client id", async () => {
    const server = new MockServer();
    const transport = new MockTransport(server);
    const client = new RoomcastClient({ url: "ws://test", transport });
    await client.join("room");
    expect(client.id).toMatch(/^srv-/);
  });

  it("local set is broadcast and reflected in state", async () => {
    const server = new MockServer();
    const t = new MockTransport(server);
    const client = new RoomcastClient({ url: "ws://test", transport: t });
    await client.join("room");

    const seen: Record<string, unknown>[] = [];
    client.onState((s) => seen.push(s));

    client.set("title", "Hello");
    expect(client.getState()).toEqual({ title: "Hello" });
    // The op frame was sent to the server.
    expect(t.sent.some((e) => e.type === "op" && e.op?.key === "title")).toBe(true);
  });

  it("two clients converge on shared state", async () => {
    const server = new MockServer();
    const ta = new MockTransport(server);
    const tb = new MockTransport(server);
    const a = new RoomcastClient({ url: "ws://test", transport: ta, actor: "A" });
    const b = new RoomcastClient({ url: "ws://test", transport: tb, actor: "B" });
    await a.join("room");
    await b.join("room");

    a.set("x", 1);
    b.set("y", 2);
    await tick();

    expect(a.getState()).toEqual({ x: 1, y: 2 });
    expect(b.getState()).toEqual({ x: 1, y: 2 });
  });

  it("concurrent writes to the same key converge deterministically", async () => {
    const server = new MockServer();
    const ta = new MockTransport(server);
    const tb = new MockTransport(server);
    const a = new RoomcastClient({ url: "ws://test", transport: ta, actor: "A" });
    const b = new RoomcastClient({ url: "ws://test", transport: tb, actor: "B" });
    await a.join("room");
    await b.join("room");

    a.set("k", "from-a");
    b.set("k", "from-b");
    await tick();

    // Both must agree on the same winner.
    expect(a.getState()).toEqual(b.getState());
  });

  it("presence join/update/leave is observed by peers", async () => {
    const server = new MockServer();
    const ta = new MockTransport(server);
    const a = new RoomcastClient({ url: "ws://test", transport: ta });
    await a.join("room");

    const presenceSnaps: Record<string, unknown>[] = [];
    a.onPresence((p) => presenceSnaps.push(p));

    const tb = new MockTransport(server);
    const b = new RoomcastClient({ url: "ws://test", transport: tb });
    await b.join("room");
    b.setPresence({ name: "Bob", cursor: { x: 5, y: 9 } });
    await tick();

    const peers = a.getPeers();
    const ids = Object.keys(peers);
    expect(ids.length).toBe(1);
    expect(peers[ids[0]!]).toEqual({ name: "Bob", cursor: { x: 5, y: 9 } });

    b.close();
    await tick();
    expect(Object.keys(a.getPeers()).length).toBe(0);
  });

  it("getPeers excludes self", async () => {
    const server = new MockServer();
    const t = new MockTransport(server);
    const client = new RoomcastClient({ url: "ws://test", transport: t });
    await client.join("room");
    client.setPresence({ me: true });
    await tick();
    expect(client.getPeers()).toEqual({});
  });

  it("reconnects after an unexpected drop and rejoins", async () => {
    vi.useFakeTimers();
    const server = new MockServer();
    const t = new MockTransport(server);
    const client = new RoomcastClient({
      url: "ws://test",
      transport: t,
      reconnectBaseMs: 10,
    });
    await client.join("room");
    const firstId = client.id;
    expect(t.connected).toBe(true);

    // Simulate a network drop.
    t.drop();
    expect(t.connected).toBe(false);

    // Advance past the backoff; reconnect runs.
    await vi.advanceTimersByTimeAsync(20);
    expect(t.connected).toBe(true);
    expect(client.id).toMatch(/^srv-/);
    // A fresh connection gets a new server id.
    expect(client.id).not.toBe(firstId);
    vi.useRealTimers();
  });

  it("replays local presence after reconnect", async () => {
    vi.useFakeTimers();
    const server = new MockServer();
    const t = new MockTransport(server);
    const client = new RoomcastClient({
      url: "ws://test",
      transport: t,
      reconnectBaseMs: 10,
    });
    await client.join("room");
    client.setPresence({ name: "Ada" });

    t.drop();
    await vi.advanceTimersByTimeAsync(20);

    // After reconnect the client should have re-sent its presence.
    const presenceFrames = t.sent.filter((e) => e.type === "presence_update");
    expect(presenceFrames.length).toBeGreaterThanOrEqual(2);
    vi.useRealTimers();
  });

  it("state survives reconnect (reseeded from welcome)", async () => {
    vi.useFakeTimers();
    const server = new MockServer();
    const t = new MockTransport(server);
    const client = new RoomcastClient({
      url: "ws://test",
      transport: t,
      reconnectBaseMs: 10,
    });
    await client.join("room");
    client.set("doc", "v1");

    t.drop();
    await vi.advanceTimersByTimeAsync(20);

    // The server's welcome reseeds the key.
    expect(client.getState()).toEqual({ doc: "v1" });
    vi.useRealTimers();
  });
});
