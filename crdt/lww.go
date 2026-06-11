// Package crdt implements a Last-Writer-Wins (LWW) map CRDT.
//
// A LWW map is a conflict-free replicated data type: every replica that
// observes the same set of operations converges to the same state,
// regardless of the order in which those operations arrive. This makes it
// safe for real-time collaboration where messages can be reordered, dropped
// and redelivered across the network.
//
// Conflict resolution uses a per-key logical timestamp (a Lamport-style
// counter paired with a node/actor id as a deterministic tiebreaker). The
// operation with the greater timestamp wins; if two operations carry the
// exact same timestamp the actor id breaks the tie. Because the winner of a
// pair of operations is a pure function of the operations themselves, the
// merge is commutative, associative and idempotent — the three properties
// required for a state-based CRDT to converge.
package crdt

import (
	"encoding/json"
	"sort"
	"sync"
)

// Timestamp is a logical clock used to order operations on a key.
//
// Counter is a Lamport counter: it is monotonically advanced past any
// timestamp the replica has seen, so causally-later writes always carry a
// strictly greater counter. Actor is a stable per-replica identifier used as
// a deterministic tiebreaker when two replicas pick the same counter
// concurrently. Without the actor tiebreaker, two concurrent writes with
// equal counters could resolve differently on different replicas and the
// CRDT would not converge.
type Timestamp struct {
	Counter uint64 `json:"counter"`
	Actor   string `json:"actor"`
}

// After reports whether t should win over other. The ordering is a total
// order over (Counter, Actor): higher counter wins, ties broken by the
// lexicographically greater actor id. The total order is what guarantees
// deterministic convergence.
func (t Timestamp) After(other Timestamp) bool {
	if t.Counter != other.Counter {
		return t.Counter > other.Counter
	}
	return t.Actor > other.Actor
}

// register is a single key's value together with the timestamp that last
// wrote it. Deletions are modelled as tombstones (Deleted == true) rather
// than removing the entry, so that a delete can win over a concurrent
// late-arriving set with a smaller timestamp.
type register struct {
	Value   json.RawMessage `json:"value,omitempty"`
	TS      Timestamp       `json:"ts"`
	Deleted bool            `json:"deleted,omitempty"`
}

// Op is a single mutation of the map. Ops are the unit of replication: they
// are produced by Set/Delete and replayed on other replicas via Apply. An Op
// is self-describing and order-independent — applying the same set of Ops in
// any order yields the same state.
type Op struct {
	Key     string          `json:"key"`
	Value   json.RawMessage `json:"value,omitempty"`
	TS      Timestamp       `json:"ts"`
	Deleted bool            `json:"deleted,omitempty"`
}

// Map is a goroutine-safe LWW-element-set map from string keys to JSON
// values. The zero value is not usable; construct one with New.
type Map struct {
	mu    sync.RWMutex
	actor string
	clock uint64
	data  map[string]register
}

// New returns an empty LWW map whose local writes are tagged with the given
// actor id. The actor id must be stable for the lifetime of the replica and
// unique across replicas (a UUID per connection works well).
func New(actor string) *Map {
	return &Map{
		actor: actor,
		data:  make(map[string]register),
	}
}

// tick advances the Lamport clock past observed and returns the next local
// timestamp. Callers must hold the write lock.
func (m *Map) tick(observed uint64) Timestamp {
	if observed > m.clock {
		m.clock = observed
	}
	m.clock++
	return Timestamp{Counter: m.clock, Actor: m.actor}
}

// Set assigns value to key as a local write and returns the Op that
// represents it. The returned Op should be broadcast to other replicas. The
// value is captured by copy so later mutation of the caller's slice does not
// affect the stored state.
func (m *Map) Set(key string, value json.RawMessage) Op {
	m.mu.Lock()
	defer m.mu.Unlock()

	ts := m.tick(0)
	v := make(json.RawMessage, len(value))
	copy(v, value)
	m.data[key] = register{Value: v, TS: ts}
	return Op{Key: key, Value: v, TS: ts}
}

// Delete removes key as a local write and returns the tombstone Op. A delete
// is itself a timestamped operation, so a delete and a concurrent set are
// resolved by the same last-writer-wins rule as two sets.
func (m *Map) Delete(key string) Op {
	m.mu.Lock()
	defer m.mu.Unlock()

	ts := m.tick(0)
	m.data[key] = register{TS: ts, Deleted: true}
	return Op{Key: key, TS: ts, Deleted: true}
}

// Apply merges a remote Op into the map and reports whether the Op changed
// local state (effective). An Op is effective only if its timestamp wins
// over the timestamp currently stored for the key; stale and duplicate Ops
// are ignored, which is what makes Apply idempotent.
//
// Apply also advances the local Lamport clock past the incoming timestamp so
// that subsequent local writes are causally ordered after everything this
// replica has observed.
func (m *Map) Apply(op Op) (effective bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if op.TS.Counter > m.clock {
		m.clock = op.TS.Counter
	}

	cur, ok := m.data[op.Key]
	if ok && !op.TS.After(cur.TS) {
		return false
	}
	m.data[op.Key] = register{Value: op.Value, TS: op.TS, Deleted: op.Deleted}
	return true
}

// Get returns the current value for key and whether the key is currently
// present (i.e. exists and is not tombstoned).
func (m *Map) Get(key string) (json.RawMessage, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	r, ok := m.data[key]
	if !ok || r.Deleted {
		return nil, false
	}
	out := make(json.RawMessage, len(r.Value))
	copy(out, r.Value)
	return out, true
}

// Snapshot returns the current live key/value pairs (excluding tombstones)
// as a plain map. The result is a copy and safe for the caller to retain.
func (m *Map) Snapshot() map[string]json.RawMessage {
	m.mu.RLock()
	defer m.mu.RUnlock()

	out := make(map[string]json.RawMessage, len(m.data))
	for k, r := range m.data {
		if r.Deleted {
			continue
		}
		v := make(json.RawMessage, len(r.Value))
		copy(v, r.Value)
		out[k] = v
	}
	return out
}

// Ops returns the full operation log needed to bring a fresh replica up to
// date, including tombstones. Ops are returned in a deterministic order
// (sorted by key) so that two equal maps produce byte-identical output. This
// is used to send initial state to a newly joined client.
func (m *Map) Ops() []Op {
	m.mu.RLock()
	defer m.mu.RUnlock()

	keys := make([]string, 0, len(m.data))
	for k := range m.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	ops := make([]Op, 0, len(keys))
	for _, k := range keys {
		r := m.data[k]
		ops = append(ops, Op{Key: k, Value: r.Value, TS: r.TS, Deleted: r.Deleted})
	}
	return ops
}
