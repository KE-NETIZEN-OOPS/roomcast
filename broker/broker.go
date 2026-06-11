// Package broker defines the cross-node fan-out abstraction used by the
// roomcast hub and ships an in-memory implementation.
//
// In a single-node deployment a room's hub can broadcast directly to its
// local connections. To scale horizontally across many server processes, a
// message published on one node must reach the clients connected to every
// other node that holds the same room. The Broker interface captures exactly
// that: publish a payload to a room "topic", and receive payloads published
// by any node (including remote ones) for rooms this node subscribes to.
//
// The default MemoryBroker keeps everything in-process and is what the test
// suite uses — no network, no external services. A Redis pub/sub broker
// implementing the same interface lives in broker/redis.go behind the
// "redis" build tag, so the core and its tests never depend on Redis.
package broker

import (
	"context"
	"sync"
)

// Message is an opaque payload routed by room. The hub encodes a wire
// Envelope into Payload; the broker treats it as bytes. Origin identifies the
// node that published the message so subscribers can ignore their own
// echo when a transport reflects published messages back.
type Message struct {
	Room    string
	Payload []byte
	Origin  string
}

// Broker fans messages out across nodes. Implementations must be safe for
// concurrent use. Publish delivers a message to every subscriber of the
// message's room (on any node). Subscribe returns a channel of messages for
// the given room; the channel is closed when ctx is cancelled.
type Broker interface {
	Publish(ctx context.Context, msg Message) error
	Subscribe(ctx context.Context, room string) (<-chan Message, error)
	Close() error
}

// MemoryBroker is a single-process Broker. It is the default and is used by
// all tests. Fan-out is a direct in-memory channel send, so there is no
// serialization or network involved.
type MemoryBroker struct {
	mu     sync.RWMutex
	subs   map[string]map[chan Message]struct{}
	closed bool
}

// NewMemoryBroker returns a ready-to-use in-memory broker.
func NewMemoryBroker() *MemoryBroker {
	return &MemoryBroker{subs: make(map[string]map[chan Message]struct{})}
}

// Publish delivers msg to all current subscribers of msg.Room. Delivery is
// non-blocking: if a subscriber's buffer is full the message is dropped for
// that subscriber rather than stalling the publisher. The hub sizes its
// buffers for expected fan-out and treats the broker as best-effort, with the
// CRDT guaranteeing eventual convergence once a client reconnects and refetches
// state.
func (b *MemoryBroker) Publish(_ context.Context, msg Message) error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return ErrClosed
	}
	for ch := range b.subs[msg.Room] {
		select {
		case ch <- msg:
		default:
		}
	}
	return nil
}

// Subscribe registers a buffered channel for room and returns it. When ctx is
// cancelled the subscription is removed and the channel closed.
func (b *MemoryBroker) Subscribe(ctx context.Context, room string) (<-chan Message, error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, ErrClosed
	}
	ch := make(chan Message, 256)
	if b.subs[room] == nil {
		b.subs[room] = make(map[chan Message]struct{})
	}
	b.subs[room][ch] = struct{}{}
	b.mu.Unlock()

	go func() {
		<-ctx.Done()
		b.mu.Lock()
		if subs, ok := b.subs[room]; ok {
			if _, ok := subs[ch]; ok {
				delete(subs, ch)
				close(ch)
			}
			if len(subs) == 0 {
				delete(b.subs, room)
			}
		}
		b.mu.Unlock()
	}()

	return ch, nil
}

// Close releases all subscriptions. Subsequent Publish/Subscribe calls return
// ErrClosed.
func (b *MemoryBroker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	for room, subs := range b.subs {
		for ch := range subs {
			close(ch)
		}
		delete(b.subs, room)
	}
	return nil
}
