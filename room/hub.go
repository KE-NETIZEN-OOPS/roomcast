// Package room implements the roomcast hub: the goroutine-safe coordinator
// that tracks the clients in each room, fans messages out (locally and, via a
// broker, across nodes), maintains presence, and owns the per-room CRDT state.
package room

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/KE-NETIZEN-OOPS/roomcast/broker"
	"github.com/KE-NETIZEN-OOPS/roomcast/crdt"
)

// Client is the hub's view of a connected participant. The transport (a real
// WebSocket or a test fake) supplies Send, which must be safe to call from
// the hub's goroutines and must not block indefinitely.
type Client struct {
	ID   string
	Send func(Envelope)
}

// Hub owns all rooms on a single node. It is safe for concurrent use. Rooms
// are created lazily on first join and torn down when their last local client
// leaves. Cross-node fan-out goes through the configured Broker; the default
// in-memory broker makes the hub fully single-node and dependency-free.
type Hub struct {
	nodeID string
	broker broker.Broker

	mu    sync.Mutex
	rooms map[string]*roomState
}

// Metrics is an optional sink the hub notifies on lifecycle events. All
// methods may be nil-safe no-ops; see the metrics package for a Prometheus
// implementation. Keeping it an interface means the core does not depend on
// any metrics library.
type Metrics interface {
	ClientJoined(room string)
	ClientLeft(room string)
	RoomOpened(room string)
	RoomClosed(room string)
	MessageBroadcast(room string)
}

type roomState struct {
	id     string
	cancel context.CancelFunc

	mu       sync.Mutex
	clients  map[string]*Client
	presence map[string]json.RawMessage
	doc      *crdt.Map
}

// New creates a hub identified by nodeID (used as the broker Origin so a node
// can ignore its own echoed messages) backed by the given broker. Pass
// broker.NewMemoryBroker() for single-node operation.
func New(nodeID string, b broker.Broker) *Hub {
	return &Hub{
		nodeID: nodeID,
		broker: b,
		rooms:  make(map[string]*roomState),
	}
}

var metricsSink Metrics

// SetMetrics installs an optional metrics sink. Safe to leave unset.
func (h *Hub) SetMetrics(m Metrics) { metricsSink = m }

func mClientJoined(r string) {
	if metricsSink != nil {
		metricsSink.ClientJoined(r)
	}
}
func mClientLeft(r string) {
	if metricsSink != nil {
		metricsSink.ClientLeft(r)
	}
}
func mRoomOpened(r string) {
	if metricsSink != nil {
		metricsSink.RoomOpened(r)
	}
}
func mRoomClosed(r string) {
	if metricsSink != nil {
		metricsSink.RoomClosed(r)
	}
}
func mBroadcast(r string) {
	if metricsSink != nil {
		metricsSink.MessageBroadcast(r)
	}
}

// getOrCreateRoom returns the room with id, creating and starting its
// broker subscription pump on first use. ctx scopes the room's broker
// subscription; it is the hub-level context passed to Join.
func (h *Hub) getOrCreateRoom(ctx context.Context, id string) *roomState {
	h.mu.Lock()
	defer h.mu.Unlock()

	if r, ok := h.rooms[id]; ok {
		return r
	}

	roomCtx, cancel := context.WithCancel(ctx)
	r := &roomState{
		id:       id,
		cancel:   cancel,
		clients:  make(map[string]*Client),
		presence: make(map[string]json.RawMessage),
		doc:      crdt.New(id), // room id seeds the doc actor for server-applied ops
	}
	h.rooms[id] = r
	mRoomOpened(id)

	// Start the cross-node pump: messages published by *other* nodes for this
	// room are delivered to local clients here.
	sub, err := h.broker.Subscribe(roomCtx, id)
	if err == nil {
		go h.pump(roomCtx, r, sub)
	}
	return r
}

// pump delivers broker messages (from any node) to local clients, skipping
// messages this node originated to avoid double-delivery.
func (h *Hub) pump(ctx context.Context, r *roomState, sub <-chan broker.Message) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-sub:
			if !ok {
				return
			}
			if msg.Origin == h.nodeID {
				continue
			}
			var env Envelope
			if err := json.Unmarshal(msg.Payload, &env); err != nil {
				continue
			}
			// Remote CRDT ops must be applied to the local doc too so that a
			// client joining this node later receives converged state.
			if env.Type == MsgOp && env.Op != nil {
				r.doc.Apply(*env.Op)
			}
			r.deliverLocal(env, "")
		}
	}
}

// Join registers a client in a room and returns a leave function the caller
// must invoke when the connection closes. It sends the joining client a
// welcome (current CRDT ops + everyone's presence) and notifies the rest of
// the room of the new participant. ctx scopes the room lifetime for broker
// subscriptions.
func (h *Hub) Join(ctx context.Context, roomID string, c *Client) (leave func()) {
	r := h.getOrCreateRoom(ctx, roomID)

	r.mu.Lock()
	r.clients[c.ID] = c
	// Build welcome from current state under the room lock.
	welcome := Envelope{
		Type:     MsgWelcome,
		ClientID: c.ID,
		Ops:      r.doc.Ops(),
		Presence: make(map[string]Presence, len(r.presence)),
	}
	for id, data := range r.presence {
		welcome.Presence[id] = Presence{Data: data}
	}
	r.mu.Unlock()

	c.Send(welcome)
	mClientJoined(roomID)

	// Announce the join to the rest of the room (local + remote).
	h.broadcast(ctx, r, Envelope{Type: MsgPresenceJoin, ClientID: c.ID}, c.ID)

	return func() { h.leave(ctx, r, c.ID) }
}

func (h *Hub) leave(ctx context.Context, r *roomState, clientID string) {
	r.mu.Lock()
	delete(r.clients, clientID)
	delete(r.presence, clientID)
	empty := len(r.clients) == 0
	r.mu.Unlock()

	mClientLeft(r.id)
	h.broadcast(ctx, r, Envelope{Type: MsgPresenceLeave, ClientID: clientID}, "")

	if empty {
		h.mu.Lock()
		// Re-check under the hub lock: another client may have joined in the gap.
		r.mu.Lock()
		stillEmpty := len(r.clients) == 0
		r.mu.Unlock()
		if stillEmpty {
			if cur, ok := h.rooms[r.id]; ok && cur == r {
				delete(h.rooms, r.id)
				r.cancel()
				mRoomClosed(r.id)
			}
		}
		h.mu.Unlock()
	}
}

// UpdatePresence records a client's latest presence blob and fans it out to
// the room. Presence is opaque to the hub.
func (h *Hub) UpdatePresence(ctx context.Context, roomID, clientID string, data json.RawMessage) {
	h.mu.Lock()
	r, ok := h.rooms[roomID]
	h.mu.Unlock()
	if !ok {
		return
	}
	r.mu.Lock()
	if _, present := r.clients[clientID]; !present {
		r.mu.Unlock()
		return
	}
	cp := make(json.RawMessage, len(data))
	copy(cp, data)
	r.presence[clientID] = cp
	r.mu.Unlock()

	h.broadcast(ctx, r, Envelope{Type: MsgPresenceUpdate, ClientID: clientID, Data: cp}, "")
}

// ApplyOp applies a client's CRDT op to the room document and broadcasts it.
// Stale/duplicate ops are still broadcast at most once — they are dropped by
// the local apply but other nodes' docs handle idempotency themselves; we only
// rebroadcast when the op is effective to cut redundant traffic.
func (h *Hub) ApplyOp(ctx context.Context, roomID string, op crdt.Op) {
	h.mu.Lock()
	r, ok := h.rooms[roomID]
	h.mu.Unlock()
	if !ok {
		return
	}
	if !r.doc.Apply(op) {
		return
	}
	opCopy := op
	h.broadcast(ctx, r, Envelope{Type: MsgOp, Op: &opCopy}, "")
}

// broadcast sends env to all local clients (except excludeID) and publishes it
// to the broker for other nodes. The broker delivery is what reaches clients
// on remote nodes; the local delivery avoids a serialization round trip for
// same-node clients.
func (h *Hub) broadcast(ctx context.Context, r *roomState, env Envelope, excludeID string) {
	r.deliverLocal(env, excludeID)
	mBroadcast(r.id)

	payload, err := json.Marshal(env)
	if err != nil {
		return
	}
	_ = h.broker.Publish(ctx, broker.Message{Room: r.id, Payload: payload, Origin: h.nodeID})
}

// deliverLocal sends env to every locally-connected client except excludeID.
func (r *roomState) deliverLocal(env Envelope, excludeID string) {
	r.mu.Lock()
	targets := make([]*Client, 0, len(r.clients))
	for id, c := range r.clients {
		if id == excludeID {
			continue
		}
		targets = append(targets, c)
	}
	r.mu.Unlock()

	for _, c := range targets {
		c.Send(env)
	}
}

// RoomInfo is a point-in-time summary of a room for the REST endpoint.
type RoomInfo struct {
	ID      string `json:"id"`
	Clients int    `json:"clients"`
	Keys    int    `json:"keys"`
}

// Rooms returns a snapshot of all open rooms on this node.
func (h *Hub) Rooms() []RoomInfo {
	h.mu.Lock()
	defer h.mu.Unlock()

	out := make([]RoomInfo, 0, len(h.rooms))
	for id, r := range h.rooms {
		r.mu.Lock()
		out = append(out, RoomInfo{ID: id, Clients: len(r.clients), Keys: len(r.doc.Snapshot())})
		r.mu.Unlock()
	}
	return out
}

// RoomCount returns the number of open rooms on this node.
func (h *Hub) RoomCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.rooms)
}
