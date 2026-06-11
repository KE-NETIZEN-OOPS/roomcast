package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"nhooyr.io/websocket"

	"github.com/KE-NETIZEN-OOPS/roomcast/broker"
	"github.com/KE-NETIZEN-OOPS/roomcast/crdt"
	"github.com/KE-NETIZEN-OOPS/roomcast/room"
)

func newTestServer(t *testing.T) (*httptest.Server, *room.Hub) {
	t.Helper()
	hub := room.New("node-1", broker.NewMemoryBroker())
	srv := New(hub, Options{})
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts, hub
}

func wsURL(httpURL, path string) string {
	return "ws" + strings.TrimPrefix(httpURL, "http") + path
}

func dial(t *testing.T, ctx context.Context, ts *httptest.Server, room string) *websocket.Conn {
	t.Helper()
	conn, _, err := websocket.Dial(ctx, wsURL(ts.URL, "/ws/"+room), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return conn
}

func readEnv(t *testing.T, ctx context.Context, conn *websocket.Conn) room.Envelope {
	t.Helper()
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var env room.Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return env
}

func writeEnv(t *testing.T, ctx context.Context, conn *websocket.Conn, env room.Envelope) {
	t.Helper()
	data, _ := json.Marshal(env)
	if err := conn.Write(ctx, websocket.MessageText, data); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func TestHealthz(t *testing.T) {
	ts, _ := newTestServer(t)
	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestWelcomeOverWebSocket(t *testing.T) {
	ts, _ := newTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn := dial(t, ctx, ts, "room1")
	defer conn.Close(websocket.StatusNormalClosure, "")

	env := readEnv(t, ctx, conn)
	if env.Type != room.MsgWelcome {
		t.Fatalf("expected welcome, got %s", env.Type)
	}
	if env.ClientID == "" {
		t.Fatal("welcome should include an assigned client id")
	}
}

func TestPresenceAndOpRoundTrip(t *testing.T) {
	ts, _ := newTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	a := dial(t, ctx, ts, "r")
	defer a.Close(websocket.StatusNormalClosure, "")
	welcomeA := readEnv(t, ctx, a)

	b := dial(t, ctx, ts, "r")
	defer b.Close(websocket.StatusNormalClosure, "")
	readEnv(t, ctx, b) // b's welcome

	// a observes b joining
	if got := readEnv(t, ctx, a); got.Type != room.MsgPresenceJoin {
		t.Fatalf("a expected presence_join, got %s", got.Type)
	}

	// b sends a presence update; a should see it
	writeEnv(t, ctx, b, room.Envelope{Type: room.MsgPresenceUpdate, Data: json.RawMessage(`{"cursor":{"x":1}}`)})
	got := readEnv(t, ctx, a)
	if got.Type != room.MsgPresenceUpdate {
		t.Fatalf("a expected presence_update, got %s", got.Type)
	}

	// b sends a CRDT op; a should receive it
	doc := crdt.New(welcomeA.ClientID)
	op := doc.Set("title", json.RawMessage(`"hi"`))
	writeEnv(t, ctx, b, room.Envelope{Type: room.MsgOp, Op: &op})
	got = readEnv(t, ctx, a)
	if got.Type != room.MsgOp || got.Op == nil || got.Op.Key != "title" {
		t.Fatalf("a expected op for title, got %+v", got)
	}
}

func TestNewClientReceivesPriorState(t *testing.T) {
	ts, _ := newTestServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	a := dial(t, ctx, ts, "r")
	defer a.Close(websocket.StatusNormalClosure, "")
	readEnv(t, ctx, a) // welcome

	doc := crdt.New("a")
	op := doc.Set("k", json.RawMessage(`"v"`))
	writeEnv(t, ctx, a, room.Envelope{Type: room.MsgOp, Op: &op})

	// Give the server a moment to apply.
	time.Sleep(50 * time.Millisecond)

	b := dial(t, ctx, ts, "r")
	defer b.Close(websocket.StatusNormalClosure, "")
	welcome := readEnv(t, ctx, b)
	if len(welcome.Ops) != 1 || welcome.Ops[0].Key != "k" {
		t.Fatalf("late joiner should receive prior state, got %+v", welcome.Ops)
	}
}

func TestGracefulShutdown(t *testing.T) {
	hub := room.New("n", broker.NewMemoryBroker())
	srv := New(hub, Options{})
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx, "127.0.0.1:0", 2*time.Second) }()

	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("shutdown returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server did not shut down in time")
	}
}
