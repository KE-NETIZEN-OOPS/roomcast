"use client";

import { useEffect, useMemo, useRef, useState } from "react";
import { RoomcastClient } from "@roomcast/client";

/**
 * Multiplayer cursors + shared todo demo.
 *
 * Presence carries each peer's live cursor (and a colour/name); the shared
 * todo list lives in the roomcast LWW-map CRDT keyed by todo id. Open this
 * page in two browser tabs pointed at the same server to see both features.
 */

interface Cursor {
  name: string;
  color: string;
  x: number;
  y: number;
}

interface Todo {
  text: string;
  done: boolean;
  createdAt: number;
}

const COLORS = ["#6ea8fe", "#f783ac", "#63e6be", "#ffd43b", "#ff922b", "#b197fc"];
const SERVER_URL =
  process.env.NEXT_PUBLIC_ROOMCAST_URL ?? "ws://localhost:8080";

function randomName(): string {
  const animals = ["Otter", "Falcon", "Lynx", "Heron", "Ibex", "Marten"];
  return animals[Math.floor(Math.random() * animals.length)]!;
}

export default function Home() {
  const [connected, setConnected] = useState(false);
  const [todos, setTodos] = useState<Record<string, Todo>>({});
  const [peers, setPeers] = useState<Record<string, Cursor>>({});
  const [draft, setDraft] = useState("");
  const clientRef = useRef<RoomcastClient | null>(null);

  const me = useMemo(
    () => ({
      name: randomName(),
      color: COLORS[Math.floor(Math.random() * COLORS.length)]!,
    }),
    [],
  );

  useEffect(() => {
    const client = new RoomcastClient({ url: SERVER_URL });
    clientRef.current = client;

    const offState = client.onState((s) => setTodos(s as Record<string, Todo>));
    const offPresence = client.onPresence((p) =>
      setPeers(p as Record<string, Cursor>),
    );

    client
      .join("demo-room")
      .then(() => {
        setConnected(true);
        client.setPresence({ ...me, x: 0, y: 0 });
      })
      .catch(() => setConnected(false));

    const onMove = (e: MouseEvent) => {
      client.setPresence({ ...me, x: e.clientX, y: e.clientY });
    };
    window.addEventListener("mousemove", onMove);

    return () => {
      window.removeEventListener("mousemove", onMove);
      offState();
      offPresence();
      client.close();
    };
  }, [me]);

  function addTodo() {
    const text = draft.trim();
    if (!text) return;
    const id = `${Date.now()}-${Math.random().toString(36).slice(2, 7)}`;
    clientRef.current?.set(id, { text, done: false, createdAt: Date.now() });
    setDraft("");
  }

  function toggle(id: string, todo: Todo) {
    clientRef.current?.set(id, { ...todo, done: !todo.done });
  }

  function remove(id: string) {
    clientRef.current?.delete(id);
  }

  const entries = Object.entries(todos).sort(
    (a, b) => a[1].createdAt - b[1].createdAt,
  );

  return (
    <main className="page">
      {Object.entries(peers).map(([id, c]) =>
        c && typeof c.x === "number" ? (
          <div key={id} className="cursor" style={{ left: c.x, top: c.y }}>
            <svg width="18" height="18" viewBox="0 0 18 18" fill={c.color}>
              <path d="M2 2l5 14 2.5-5.5L15 8z" />
            </svg>
            <span className="tag" style={{ background: c.color }}>
              {c.name}
            </span>
          </div>
        ) : null,
      )}

      <h1>roomcast demo</h1>
      <p className="sub">
        Multiplayer cursors + a CRDT-backed shared todo list. Open this page in
        a second tab to see it sync.
      </p>

      <div className="panel">
        <div className="status">
          {connected ? (
            <>
              Connected as <strong style={{ color: me.color }}>{me.name}</strong>
              {" · "}
              {Object.keys(peers).length} peer
              {Object.keys(peers).length === 1 ? "" : "s"} online
            </>
          ) : (
            <>Connecting to {SERVER_URL} … (start the Go server first)</>
          )}
        </div>
        <div className="peers">
          {Object.entries(peers).map(([id, c]) => (
            <span key={id} className="pill">
              {c?.name ?? id.slice(0, 6)}
            </span>
          ))}
        </div>
      </div>

      <div className="panel">
        <div className="row">
          <input
            type="text"
            placeholder="Add a todo…"
            value={draft}
            onChange={(e) => setDraft(e.target.value)}
            onKeyDown={(e) => e.key === "Enter" && addTodo()}
          />
          <button onClick={addTodo}>Add</button>
        </div>

        <ul className="todos">
          {entries.length === 0 && (
            <li style={{ borderTop: "none", color: "var(--muted)" }}>
              No todos yet — add one, then watch it appear in your other tab.
            </li>
          )}
          {entries.map(([id, todo]) => (
            <li key={id} className={todo.done ? "done" : ""}>
              <input
                type="checkbox"
                checked={todo.done}
                onChange={() => toggle(id, todo)}
              />
              <span className="label">{todo.text}</span>
              <button className="ghost" onClick={() => remove(id)}>
                Delete
              </button>
            </li>
          ))}
        </ul>
      </div>
    </main>
  );
}
