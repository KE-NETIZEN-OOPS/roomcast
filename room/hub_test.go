package room

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/KE-NETIZEN-OOPS/roomcast/broker"
	"github.com/KE-NETIZEN-OOPS/roomcast/crdt"
)

// recorder is a fake client transport that records the envelopes it receives.
type recorder struct {
	mu   sync.Mutex
	msgs []Envelope
}

func (r *recorder) send(e Envelope) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.msgs = append(r.msgs, e)
}

func (r *recorder) snapshot() []Envelope {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Envelope(nil), r.msgs...)
}

func (r *recorder) countType(t MsgType) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, m := range r.msgs {
		if m.Type == t {
			n++
		}
	}
	return n
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("condition not met within deadline")
}

func newHub() *Hub { return New("node-test", broker.NewMemoryBroker()) }

func TestJoinSendsWelcome(t *testing.T) {
	h := newHub()
	ctx := context.Background()
	rec := &recorder{}
	leave := h.Join(ctx, "r", &Client{ID: "c1", Send: rec.send})
	defer leave()

	msgs := rec.snapshot()
	if len(msgs) == 0 || msgs[0].Type != MsgWelcome {
		t.Fatalf("expected first message to be welcome, got %+v", msgs)
	}
	if msgs[0].ClientID != "c1" {
		t.Fatalf("welcome should carry client id, got %q", msgs[0].ClientID)
	}
}

func TestPresenceJoinBroadcast(t *testing.T) {
	h := newHub()
	ctx := context.Background()

	rec1 := &recorder{}
	leave1 := h.Join(ctx, "r", &Client{ID: "c1", Send: rec1.send})
	defer leave1()

	rec2 := &recorder{}
	leave2 := h.Join(ctx, "r", &Client{ID: "c2", Send: rec2.send})
	defer leave2()

	// c1 should observe c2 joining.
	waitFor(t, func() bool { return rec1.countType(MsgPresenceJoin) >= 1 })
	// c2 should NOT receive a presence_join for itself.
	if rec2.countType(MsgPresenceJoin) != 0 {
		t.Fatal("joining client should not get presence_join for itself")
	}
}

func TestPresenceUpdateAndLeave(t *testing.T) {
	h := newHub()
	ctx := context.Background()

	rec1 := &recorder{}
	h.Join(ctx, "r", &Client{ID: "c1", Send: rec1.send})

	rec2 := &recorder{}
	leave2 := h.Join(ctx, "r", &Client{ID: "c2", Send: rec2.send})

	h.UpdatePresence(ctx, "r", "c2", json.RawMessage(`{"x":1}`))
	waitFor(t, func() bool { return rec1.countType(MsgPresenceUpdate) >= 1 })

	leave2()
	waitFor(t, func() bool { return rec1.countType(MsgPresenceLeave) >= 1 })
}

func TestWelcomeIncludesExistingState(t *testing.T) {
	h := newHub()
	ctx := context.Background()

	h.Join(ctx, "r", &Client{ID: "c1", Send: func(Envelope) {}})
	h.UpdatePresence(ctx, "r", "c1", json.RawMessage(`{"name":"a"}`))

	doc := crdt.New("c1")
	op := doc.Set("title", json.RawMessage(`"hello"`))
	h.ApplyOp(ctx, "r", op)

	rec2 := &recorder{}
	h.Join(ctx, "r", &Client{ID: "c2", Send: rec2.send})

	welcome := rec2.snapshot()[0]
	if welcome.Type != MsgWelcome {
		t.Fatal("expected welcome")
	}
	if len(welcome.Ops) != 1 || welcome.Ops[0].Key != "title" {
		t.Fatalf("welcome should carry crdt ops, got %+v", welcome.Ops)
	}
	if _, ok := welcome.Presence["c1"]; !ok {
		t.Fatalf("welcome should carry c1 presence, got %+v", welcome.Presence)
	}
}

func TestOpBroadcastConverges(t *testing.T) {
	h := newHub()
	ctx := context.Background()

	rec1 := &recorder{}
	h.Join(ctx, "r", &Client{ID: "c1", Send: rec1.send})
	rec2 := &recorder{}
	h.Join(ctx, "r", &Client{ID: "c2", Send: rec2.send})

	doc := crdt.New("c1")
	op := doc.Set("k", json.RawMessage(`42`))
	h.ApplyOp(ctx, "r", op)

	// Both other clients should receive the op (c1 is the applier; broadcast
	// excludes nobody here since ApplyOp uses empty excludeID).
	waitFor(t, func() bool { return rec2.countType(MsgOp) >= 1 })

	// Reapplying the same op is a no-op and must not rebroadcast.
	before := rec2.countType(MsgOp)
	h.ApplyOp(ctx, "r", op)
	time.Sleep(20 * time.Millisecond)
	if rec2.countType(MsgOp) != before {
		t.Fatal("duplicate op should not be rebroadcast")
	}
}

func TestRoomTornDownWhenEmpty(t *testing.T) {
	h := newHub()
	ctx := context.Background()

	leave := h.Join(ctx, "r", &Client{ID: "c1", Send: func(Envelope) {}})
	if h.RoomCount() != 1 {
		t.Fatalf("expected 1 room, got %d", h.RoomCount())
	}
	leave()
	if h.RoomCount() != 0 {
		t.Fatalf("expected room torn down, got %d", h.RoomCount())
	}
}

func TestRoomsInfo(t *testing.T) {
	h := newHub()
	ctx := context.Background()
	h.Join(ctx, "r", &Client{ID: "c1", Send: func(Envelope) {}})

	doc := crdt.New("c1")
	h.ApplyOp(ctx, "r", doc.Set("k", json.RawMessage(`1`)))

	info := h.Rooms()
	if len(info) != 1 || info[0].Clients != 1 || info[0].Keys != 1 {
		t.Fatalf("unexpected room info: %+v", info)
	}
}
