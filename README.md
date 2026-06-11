# roomcast

**An open-source, self-hostable real-time collaboration engine.** roomcast gives
any app multiplayer superpowers — **rooms**, **presence** (who's connected plus
live cursors/state), and **conflict-free shared state** — over WebSockets, with
optional horizontal scale across nodes. Think a small, readable core in the
spirit of PartyKit / Liveblocks that you run yourself.

The shared state is backed by a **Last-Writer-Wins (LWW) map CRDT**: concurrent
edits from any number of clients converge to the same value deterministically,
regardless of the order in which messages arrive, are dropped, or are
redelivered. That property is the heart of the project and it is tested hard
(reordered ops, duplicates, tombstones, multi-replica convergence).

```
github.com/KE-NETIZEN-OOPS/roomcast   — Go engine + runnable server
@roomcast/client                      — typed TypeScript client SDK
examples/demo                         — Next.js "cursors + shared todo" demo
```

---

## Architecture

```mermaid
flowchart LR
  subgraph Clients
    C1["Browser tab A<br/>RoomcastClient + LWWMap"]
    C2["Browser tab B<br/>RoomcastClient + LWWMap"]
    C3["Browser tab C"]
  end

  subgraph NodeA["roomcast node A"]
    WSA["WebSocket /ws/&lt;room&gt;"] --> HUBA["Hub<br/>rooms · presence · CRDT doc"]
  end
  subgraph NodeB["roomcast node B"]
    WSB["WebSocket /ws/&lt;room&gt;"] --> HUBB["Hub<br/>rooms · presence · CRDT doc"]
  end

  C1 -- WS --> WSA
  C2 -- WS --> WSA
  C3 -- WS --> WSB

  HUBA <--> BR[("Broker<br/>in-memory default<br/>or Redis pub/sub")]
  HUBB <--> BR

  HUBA -. metrics .-> P["/metrics (Prometheus)"]
  HUBA -. health .-> R["/healthz · /rooms (REST)"]
```

- **Clients** keep a local copy of the LWW map and apply remote ops as they
  arrive — the UI stays responsive and converges with everyone else.
- Each **node** runs a goroutine-safe **Hub** that owns the rooms it serves:
  tracking connections, broadcasting presence, and holding the authoritative
  CRDT document per room.
- The **Broker** fans messages out *across nodes*. The default is fully
  in-memory (single node, zero dependencies — this is what the tests use). A
  Redis pub/sub broker implements the same interface for horizontal scale and
  is compiled only with `-tags redis`.

---

## Wire protocol

One JSON envelope type flows in both directions over the WebSocket. The room id
is in the connection path (`/ws/<roomId>`); the server assigns each connection a
`clientId` and echoes it in the welcome. The protocol is defined once in
[`room/protocol.go`](room/protocol.go) and mirrored in
[`sdk/src/protocol.ts`](sdk/src/protocol.ts).

```jsonc
// Envelope — exactly one payload group is populated per "type"
{
  "type": "welcome | presence_join | presence_update | presence_leave | op",
  "clientId": "uuid",                 // sender/subject of the message
  "ops":  [ /* Op */ ],               // welcome only: full CRDT op log
  "presence": { "id": { "data": ... } }, // welcome only: everyone's presence
  "op":   { /* Op */ },               // op only: a single CRDT mutation
  "data": { /* ... */ }               // presence_update only: the blob
}
```

| `type`            | Direction        | Meaning                                                  |
| ----------------- | ---------------- | -------------------------------------------------------- |
| `welcome`         | server → client  | Sent on connect: current `ops` + everyone's `presence`.  |
| `presence_join`   | server → client  | A client joined the room.                                |
| `presence_update` | client ↔ server  | A presence blob changed; server fans it out.             |
| `presence_leave`  | server → client  | A client left the room.                                  |
| `op`              | client ↔ server  | A single CRDT mutation; idempotent and order-independent.|

An **Op** is one LWW mutation:

```jsonc
{
  "key": "todo-123",
  "value": { "text": "buy milk", "done": false },   // omitted for deletes
  "ts": { "counter": 7, "actor": "client-uuid" },   // logical timestamp
  "deleted": false                                   // tombstone flag
}
```

**Conflict resolution.** Each key holds the value written by the op with the
greatest timestamp. The timestamp is a total order over `(counter, actor)`:
higher Lamport `counter` wins; ties are broken by the lexicographically greater
`actor` id. Because the winner of any pair of ops is a pure function of the ops
themselves, merging is commutative, associative and idempotent — the three
properties that make the map converge. Deletes are tombstones, so a delete and a
concurrent set resolve under the same rule.

---

## Quickstart

### 1. Run the engine

```bash
go run ./cmd/roomcast            # listens on :8080 (set ROOMCAST_ADDR to change)

curl localhost:8080/healthz      # {"status":"ok","rooms":0}
curl localhost:8080/rooms        # [] — JSON list of open rooms
# /metrics exposes Prometheus connection/room/message counters
```

### 2. Use the client SDK

```ts
import { RoomcastClient } from "@roomcast/client";

const client = new RoomcastClient({ url: "ws://localhost:8080" });
await client.join("my-room");

// presence: anything JSON-serializable (cursor, name, selection…)
client.setPresence({ name: "Ada", cursor: { x: 10, y: 20 } });
client.onPresence((peers) => render(peers)); // peers excludes yourself

// shared state: a CRDT map keyed by id
client.set("todo-1", { text: "ship roomcast", done: false });
client.onState((state) => render(state));    // converged view for everyone
client.delete("todo-1");
```

The client reconnects with exponential backoff, rejoins the room, replays its
presence, and is reseeded from the server's welcome — a reconnect can never
corrupt shared state because the LWW merge is idempotent.

### 3. Try the demo

```bash
go run ./cmd/roomcast            # terminal 1: the engine

cd sdk && npm install && npm run build   # build the SDK the demo depends on
cd ../examples/demo && npm install && npm run dev
# open http://localhost:3000 in two tabs — cursors + todos sync live
```

### Scale across nodes (optional)

The default broker is in-memory. For multiple server processes behind a load
balancer, build with the Redis broker and point every node at the same Redis:

```bash
go build -tags redis ./cmd/roomcast
```

Both brokers implement the same `broker.Broker` interface, so the hub is
unaware of which one it is using.

---

## Repository layout

```
crdt/            LWW-map CRDT — pure, the centerpiece, heavily tested
broker/          Broker interface + in-memory default (+ Redis behind -tags redis)
room/            Hub: rooms, presence, CRDT doc, cross-node fan-out; wire protocol
server/          WebSocket endpoint + REST (/healthz, /rooms) + graceful shutdown
metrics/         Optional Prometheus collectors (no core dependency)
cmd/roomcast/    Runnable server binary
sdk/             @roomcast/client — typed TS SDK, mock-transport unit tests
examples/demo/   Next.js multiplayer cursors + shared todo demo
```

---

## Testing

```bash
go test -race ./...      # engine: CRDT convergence, hub, broker, WS round-trips
cd sdk && npm test       # SDK: LWW convergence, join/presence/reconnect (mock transport)
```

Everything is **offline-testable**: no network, no Redis, no secrets. The
WebSocket tests run against `httptest`, the broker tests use the in-memory
implementation, and the SDK tests use a mock transport plus a fake in-process
server. Redis is behind a build tag and never imported by the default build or
the tests.

> The race detector requires CGO (a C toolchain). CI runs `go test -race` on
> `ubuntu-latest`; on a Windows box without gcc, run `go test ./...` instead.

---

## Scope — what this is and isn't

**Is:**

- A small, readable, self-hostable collaboration core: rooms, presence, and a
  conflict-free shared **key/value map**.
- A correct, well-tested **LWW-map CRDT** with deterministic convergence under
  reordering, duplication, and concurrent deletes.
- A clean `Broker` seam so single-node (in-memory) and multi-node (Redis)
  deployments share the same code path.

**Isn't:**

- **Not a rich-text / sequence CRDT.** roomcast does LWW *map* semantics only.
  Concurrent edits to the *same key* resolve last-writer-wins (one side's value
  wins wholesale) — it does **not** merge text character-by-character the way
  RGA / Yjs / Automerge do. Model collaborative documents as many small keys,
  or bring your own sequence CRDT on top.
- **Not durable by default.** Room state lives in memory and is rebuilt from
  clients on restart; there is no built-in persistence layer.
- **Not an auth system.** The server pins the `clientId` per connection but
  does not authenticate users or authorize rooms — put it behind your own
  auth/gateway. `AllowedOrigins` is the only built-in guard and defaults to
  permissive for local development.
- **Not exactly-once delivery.** Broker fan-out is best-effort; correctness
  comes from the CRDT (idempotent, order-independent) plus state reseeding on
  reconnect, not from a reliable message bus.

---

## License

MIT © 2026 Abed Kamau
