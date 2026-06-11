//go:build redis

// Package broker's Redis implementation. It is compiled only when the "redis"
// build tag is set (go build -tags redis ./...). This keeps the redis client
// out of the default build and out of the test suite, which must run with no
// external services. The implementation satisfies the same Broker interface
// as MemoryBroker, so the hub is unaware of which one it is using.
package broker

import (
	"context"
	"sync"

	"github.com/redis/go-redis/v9"
)

// RedisBroker fans messages out across nodes using Redis pub/sub. Each room
// maps to a Redis channel named "roomcast:room:<id>". A message published on
// any node is delivered to every node subscribed to that room's channel.
type RedisBroker struct {
	rdb    *redis.Client
	prefix string

	mu     sync.Mutex
	closed bool
}

// NewRedisBroker connects to Redis at addr (e.g. "localhost:6379") and returns
// a broker. The connection is verified with a PING.
func NewRedisBroker(ctx context.Context, addr, password string, db int) (*RedisBroker, error) {
	rdb := redis.NewClient(&redis.Options{Addr: addr, Password: password, DB: db})
	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, err
	}
	return &RedisBroker{rdb: rdb, prefix: "roomcast:room:"}, nil
}

func (b *RedisBroker) channel(room string) string { return b.prefix + room }

// Publish sends msg.Payload to the room's Redis channel.
func (b *RedisBroker) Publish(ctx context.Context, msg Message) error {
	return b.rdb.Publish(ctx, b.channel(msg.Room), msg.Payload).Err()
}

// Subscribe opens a Redis subscription for room and adapts it to a Message
// channel. The subscription is closed and the channel drained when ctx is
// cancelled.
func (b *RedisBroker) Subscribe(ctx context.Context, room string) (<-chan Message, error) {
	sub := b.rdb.Subscribe(ctx, b.channel(room))
	out := make(chan Message, 256)
	rc := sub.Channel()

	go func() {
		defer close(out)
		defer sub.Close()
		for {
			select {
			case <-ctx.Done():
				return
			case rmsg, ok := <-rc:
				if !ok {
					return
				}
				select {
				case out <- Message{Room: room, Payload: []byte(rmsg.Payload)}:
				case <-ctx.Done():
					return
				default:
				}
			}
		}
	}()

	return out, nil
}

// Close closes the underlying Redis client.
func (b *RedisBroker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	return b.rdb.Close()
}
