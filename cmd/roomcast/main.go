// Command roomcast runs the collaboration engine server.
//
// By default it uses the in-memory broker (single node) and listens on :8080.
// Set ROOMCAST_ADDR to change the address. Cross-node scale via Redis is
// available in a build compiled with `-tags redis` (see broker/redis.go); the
// default binary intentionally has no external dependencies.
//
//	go run ./cmd/roomcast
//	curl localhost:8080/healthz
//	# connect a WebSocket client to ws://localhost:8080/ws/<roomId>
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/KE-NETIZEN-OOPS/roomcast/broker"
	"github.com/KE-NETIZEN-OOPS/roomcast/metrics"
	"github.com/KE-NETIZEN-OOPS/roomcast/room"
	"github.com/KE-NETIZEN-OOPS/roomcast/server"
)

func main() {
	addr := os.Getenv("ROOMCAST_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	nodeID := os.Getenv("ROOMCAST_NODE_ID")
	if nodeID == "" {
		nodeID = uuid.NewString()
	}

	// Default single-node broker. Swap for a Redis broker in a -tags redis
	// build for horizontal scale.
	b := broker.NewMemoryBroker()
	hub := room.New(nodeID, b)

	// Optional Prometheus metrics at /metrics.
	m := metrics.New()
	hub.SetMetrics(m)

	srv := server.New(hub, server.Options{})

	// Mount the engine handler plus /metrics.
	mux := http.NewServeMux()
	mux.Handle("/metrics", m.Handler())
	mux.Handle("/", srv.Handler())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	httpServer := &http.Server{Addr: addr, Handler: mux}

	go func() {
		<-ctx.Done()
		log.Println("roomcast: shutting down...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
		_ = b.Close()
	}()

	log.Printf("roomcast: node=%s listening on %s", nodeID, addr)
	if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("roomcast: %v", err)
	}
	log.Println("roomcast: stopped")
}
