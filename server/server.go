// Package server wires the roomcast hub to HTTP: a WebSocket endpoint for
// real-time room traffic and a small REST surface for health and room info.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"nhooyr.io/websocket"

	"github.com/KE-NETIZEN-OOPS/roomcast/room"
)

// Server is the HTTP front end for a Hub. Construct it with New and mount
// Handler() on an http.Server, or use Run for a self-contained binary with
// graceful shutdown.
type Server struct {
	hub  *room.Hub
	opts Options
}

// Options configures the server. The zero value is usable: it allows all
// origins (suitable for local development and same-origin embedding) and uses
// sensible timeouts. Tighten AllowedOrigins for production.
type Options struct {
	// AllowedOrigins, if non-empty, restricts WebSocket upgrades to these
	// Origin header hosts. Empty means accept any origin.
	AllowedOrigins []string
	// WriteTimeout bounds a single message write to a slow client.
	WriteTimeout time.Duration
}

// New returns a server backed by hub.
func New(hub *room.Hub, opts Options) *Server {
	if opts.WriteTimeout == 0 {
		opts.WriteTimeout = 10 * time.Second
	}
	return &Server{hub: hub, opts: opts}
}

// Handler returns the HTTP handler exposing:
//
//	GET  /ws/{roomId}   WebSocket upgrade, joins the room
//	GET  /healthz       liveness probe
//	GET  /rooms         JSON list of open rooms on this node
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/rooms", s.handleRooms)
	mux.HandleFunc("/ws/", s.handleWS)
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "rooms": s.hub.RoomCount()})
}

func (s *Server) handleRooms(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.hub.Rooms())
}

// handleWS upgrades the connection, joins the room named in the path, and runs
// the read loop until the client disconnects or the request context is
// cancelled (e.g. on server shutdown).
func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	roomID := strings.TrimPrefix(r.URL.Path, "/ws/")
	if roomID == "" || strings.Contains(roomID, "/") {
		http.Error(w, "invalid room id", http.StatusBadRequest)
		return
	}

	acceptOpts := &websocket.AcceptOptions{}
	if len(s.opts.AllowedOrigins) > 0 {
		acceptOpts.OriginPatterns = s.opts.AllowedOrigins
	} else {
		acceptOpts.InsecureSkipVerify = true
	}

	conn, err := websocket.Accept(w, r, acceptOpts)
	if err != nil {
		return
	}
	defer conn.CloseNow()

	clientID := uuid.NewString()
	ctx := r.Context()

	// Serialize writes to this connection through a single goroutine via a
	// buffered channel, so the hub can call Send from any goroutine safely.
	out := make(chan room.Envelope, 64)
	send := func(env room.Envelope) {
		select {
		case out <- env:
		case <-ctx.Done():
		}
	}

	leave := s.hub.Join(ctx, roomID, &room.Client{ID: clientID, Send: send})
	defer leave()

	// Writer goroutine.
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for {
			select {
			case <-ctx.Done():
				return
			case env := <-out:
				wctx, cancel := context.WithTimeout(ctx, s.opts.WriteTimeout)
				err := writeJSON(wctx, conn, env)
				cancel()
				if err != nil {
					return
				}
			}
		}
	}()

	// Read loop: decode client envelopes and apply them to the hub.
	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			break
		}
		var env room.Envelope
		if err := json.Unmarshal(data, &env); err != nil {
			continue
		}
		s.dispatch(ctx, roomID, clientID, env)
	}

	<-writerDone
}

// dispatch routes an inbound client envelope to the hub. The server stamps the
// authoritative clientId so a client cannot impersonate another.
func (s *Server) dispatch(ctx context.Context, roomID, clientID string, env room.Envelope) {
	switch env.Type {
	case room.MsgPresenceUpdate:
		s.hub.UpdatePresence(ctx, roomID, clientID, env.Data)
	case room.MsgOp:
		if env.Op != nil {
			op := *env.Op
			// The op's actor is set by the client; we trust it for CRDT
			// ordering but pin presence/identity server-side elsewhere.
			s.hub.ApplyOp(ctx, roomID, op)
		}
	default:
		// join is implicit; unknown message types are ignored.
	}
}

func writeJSON(ctx context.Context, conn *websocket.Conn, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, data)
}

// Run starts an http.Server on addr and blocks until ctx is cancelled, then
// shuts down gracefully within the grace period.
func (s *Server) Run(ctx context.Context, addr string, grace time.Duration) error {
	httpServer := &http.Server{
		Addr:    addr,
		Handler: s.Handler(),
	}

	errCh := make(chan error, 1)
	go func() {
		err := httpServer.ListenAndServe()
		if !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), grace)
		defer cancel()
		return httpServer.Shutdown(shutdownCtx)
	}
}
