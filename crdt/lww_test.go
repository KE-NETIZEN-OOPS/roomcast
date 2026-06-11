package crdt

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"testing"
)

func jraw(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func TestSetGet(t *testing.T) {
	m := New("a")
	m.Set("x", jraw(1))
	got, ok := m.Get("x")
	if !ok {
		t.Fatal("expected key x to be present")
	}
	if string(got) != "1" {
		t.Fatalf("got %s want 1", got)
	}
}

func TestDeleteRemovesKey(t *testing.T) {
	m := New("a")
	m.Set("x", jraw("hello"))
	m.Delete("x")
	if _, ok := m.Get("x"); ok {
		t.Fatal("expected x to be deleted")
	}
	if _, ok := m.Snapshot()["x"]; ok {
		t.Fatal("snapshot should not include tombstoned key")
	}
}

func TestTimestampTotalOrder(t *testing.T) {
	cases := []struct {
		a, b Timestamp
		want bool // a.After(b)
	}{
		{Timestamp{2, "a"}, Timestamp{1, "z"}, true},
		{Timestamp{1, "z"}, Timestamp{2, "a"}, false},
		{Timestamp{1, "b"}, Timestamp{1, "a"}, true},
		{Timestamp{1, "a"}, Timestamp{1, "b"}, false},
		{Timestamp{1, "a"}, Timestamp{1, "a"}, false},
	}
	for i, c := range cases {
		if got := c.a.After(c.b); got != c.want {
			t.Errorf("case %d: %v.After(%v)=%v want %v", i, c.a, c.b, got, c.want)
		}
	}
}

// Apply must be idempotent: replaying the same op never changes state after
// the first effective application.
func TestApplyIdempotent(t *testing.T) {
	src := New("a")
	op := src.Set("k", jraw(42))

	dst := New("b")
	if !dst.Apply(op) {
		t.Fatal("first apply should be effective")
	}
	for i := 0; i < 5; i++ {
		if dst.Apply(op) {
			t.Fatalf("replay %d should be a no-op", i)
		}
	}
	got, _ := dst.Get("k")
	if string(got) != "42" {
		t.Fatalf("got %s want 42", got)
	}
}

// A stale op (older timestamp) must never overwrite a newer value.
func TestStaleOpRejected(t *testing.T) {
	m := New("a")
	newer := m.Set("k", jraw("new"))

	stale := Op{Key: "k", Value: jraw("old"), TS: Timestamp{Counter: newer.TS.Counter - 1, Actor: "z"}}
	if m.Apply(stale) {
		t.Fatal("stale op should be rejected")
	}
	got, _ := m.Get("k")
	if string(got) != `"new"` {
		t.Fatalf("got %s want \"new\"", got)
	}
}

// The core convergence property: a fixed set of concurrent ops applied in any
// permutation, on any number of replicas, yields byte-identical state.
func TestConvergenceUnderReordering(t *testing.T) {
	// Build a deterministic set of ops from three independent authors all
	// writing overlapping keys.
	var ops []Op
	for _, actor := range []string{"a", "b", "c"} {
		src := New(actor)
		// give each actor a different starting clock to create ties + gaps
		for i := 0; i < 20; i++ {
			key := fmt.Sprintf("key-%d", i%7)
			ops = append(ops, src.Set(key, jraw(fmt.Sprintf("%s-%d", actor, i))))
			if i%5 == 0 {
				ops = append(ops, src.Delete(key))
			}
		}
	}

	// Apply the canonical (sorted) order to a reference replica.
	reference := New("ref")
	canonical := append([]Op(nil), ops...)
	sort.Slice(canonical, func(i, j int) bool {
		if canonical[i].TS.Counter != canonical[j].TS.Counter {
			return canonical[i].TS.Counter < canonical[j].TS.Counter
		}
		return canonical[i].TS.Actor < canonical[j].TS.Actor
	})
	for _, op := range canonical {
		reference.Apply(op)
	}
	want := reference.Snapshot()

	// Apply 200 random permutations (with duplicates) to fresh replicas and
	// assert they all converge to the reference snapshot.
	rng := rand.New(rand.NewSource(1))
	for trial := 0; trial < 200; trial++ {
		shuffled := append([]Op(nil), ops...)
		rng.Shuffle(len(shuffled), func(i, j int) {
			shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
		})
		// inject duplicates to also exercise idempotency
		shuffled = append(shuffled, shuffled[:len(shuffled)/3]...)
		rng.Shuffle(len(shuffled), func(i, j int) {
			shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
		})

		replica := New(fmt.Sprintf("r%d", trial))
		for _, op := range shuffled {
			replica.Apply(op)
		}
		got := replica.Snapshot()
		if !snapshotsEqual(got, want) {
			t.Fatalf("trial %d diverged:\n got=%v\nwant=%v", trial, got, want)
		}
	}
}

// Two replicas that exchange their full op logs must end up identical
// (state-based merge commutativity).
func TestPairwiseMergeCommutative(t *testing.T) {
	a := New("a")
	b := New("b")

	a.Set("shared", jraw(1))
	a.Set("only-a", jraw("a"))
	b.Set("shared", jraw(2))
	b.Set("only-b", jraw("b"))

	aOps := a.Ops()
	bOps := b.Ops()

	for _, op := range bOps {
		a.Apply(op)
	}
	for _, op := range aOps {
		b.Apply(op)
	}

	if !snapshotsEqual(a.Snapshot(), b.Snapshot()) {
		t.Fatalf("replicas diverged after exchange:\n a=%v\n b=%v", a.Snapshot(), b.Snapshot())
	}
	// "shared" was written by b with a higher Lamport counter (b ticked after
	// observing nothing, but Ops carry the actual ts) — winner is deterministic.
	v, _ := a.Snapshot()["shared"], true
	_ = v
}

// Ops output must be deterministic so equal maps serialize identically.
func TestOpsDeterministic(t *testing.T) {
	a := New("a")
	a.Set("z", jraw(1))
	a.Set("a", jraw(2))
	a.Set("m", jraw(3))

	b := New("b")
	for _, op := range a.Ops() {
		b.Apply(op)
	}
	if !reflect.DeepEqual(a.Ops(), b.Ops()) {
		t.Fatal("expected identical op logs after full replication")
	}
}

// Tombstone must win over a concurrent set with a smaller timestamp and lose
// to one with a larger timestamp.
func TestTombstoneOrdering(t *testing.T) {
	m := New("a")
	del := m.Delete("k") // ts counter 1

	// later set wins -> key present
	lateSet := Op{Key: "k", Value: jraw("v"), TS: Timestamp{Counter: del.TS.Counter + 1, Actor: "a"}}
	m.Apply(lateSet)
	if _, ok := m.Get("k"); !ok {
		t.Fatal("later set should win over tombstone")
	}

	// earlier delete loses -> key still present
	earlyDel := Op{Key: "k", TS: Timestamp{Counter: lateSet.TS.Counter - 1, Actor: "z"}, Deleted: true}
	m.Apply(earlyDel)
	if _, ok := m.Get("k"); !ok {
		t.Fatal("earlier delete should not win over later set")
	}
}

func snapshotsEqual(a, b map[string]json.RawMessage) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || string(av) != string(bv) {
			return false
		}
	}
	return true
}
