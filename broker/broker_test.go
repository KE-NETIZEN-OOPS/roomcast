package broker

import (
	"context"
	"testing"
	"time"
)

func TestMemoryBrokerPublishSubscribe(t *testing.T) {
	b := NewMemoryBroker()
	defer b.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch, err := b.Subscribe(ctx, "room1")
	if err != nil {
		t.Fatal(err)
	}

	if err := b.Publish(ctx, Message{Room: "room1", Payload: []byte("hi"), Origin: "n1"}); err != nil {
		t.Fatal(err)
	}

	select {
	case msg := <-ch:
		if string(msg.Payload) != "hi" {
			t.Fatalf("got %s", msg.Payload)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for message")
	}
}

func TestMemoryBrokerRoomIsolation(t *testing.T) {
	b := NewMemoryBroker()
	defer b.Close()
	ctx := context.Background()

	chA, _ := b.Subscribe(ctx, "a")
	chB, _ := b.Subscribe(ctx, "b")

	b.Publish(ctx, Message{Room: "a", Payload: []byte("x")})

	select {
	case <-chA:
	case <-time.After(time.Second):
		t.Fatal("subscriber a should have received message")
	}
	select {
	case <-chB:
		t.Fatal("subscriber b should NOT receive room a's message")
	case <-time.After(50 * time.Millisecond):
	}
}

func TestMemoryBrokerUnsubscribeOnCancel(t *testing.T) {
	b := NewMemoryBroker()
	defer b.Close()

	ctx, cancel := context.WithCancel(context.Background())
	ch, _ := b.Subscribe(ctx, "room")
	cancel()

	// channel should be closed
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("expected channel closed after cancel")
		}
	case <-time.After(time.Second):
		t.Fatal("channel was not closed after cancel")
	}
}

func TestMemoryBrokerClosed(t *testing.T) {
	b := NewMemoryBroker()
	b.Close()
	if err := b.Publish(context.Background(), Message{Room: "r"}); err != ErrClosed {
		t.Fatalf("got %v want ErrClosed", err)
	}
	if _, err := b.Subscribe(context.Background(), "r"); err != ErrClosed {
		t.Fatalf("got %v want ErrClosed", err)
	}
}
