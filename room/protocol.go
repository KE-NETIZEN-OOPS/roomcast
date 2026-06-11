package room

import (
	"encoding/json"

	"github.com/KE-NETIZEN-OOPS/roomcast/crdt"
)

// MsgType enumerates the message types exchanged over the WebSocket. The same
// set of strings is implemented by the TypeScript client SDK — see
// sdk/src/protocol.ts. Keep the two in sync; the protocol is documented in
// the README.
type MsgType string

const (
	// Client -> server: sent implicitly by the connection URL (the room id is
	// in the path), this type is reserved for future explicit joins.
	MsgJoin MsgType = "join"

	// Server -> client: the initial state delivered right after a client
	// connects: the current CRDT op log plus the presence of everyone already
	// in the room, and the client's own assigned id.
	MsgWelcome MsgType = "welcome"

	// Server -> client: another client joined the room.
	MsgPresenceJoin MsgType = "presence_join"
	// Bidirectional: a presence blob was updated. Client sends its own; server
	// fans it out to the rest of the room.
	MsgPresenceUpdate MsgType = "presence_update"
	// Server -> client: a client left the room.
	MsgPresenceLeave MsgType = "presence_leave"

	// Bidirectional: a single CRDT op. Client sends local mutations; server
	// broadcasts remote ones. Ops are idempotent and order-independent.
	MsgOp MsgType = "op"
)

// Envelope is the single on-the-wire frame. Exactly one of the typed payload
// fields is populated depending on Type. Using one envelope keeps decoding
// simple and the protocol self-describing.
type Envelope struct {
	Type MsgType `json:"type"`

	// ClientID identifies the sender/subject of the message. Assigned by the
	// server on connect and echoed in welcome.
	ClientID string `json:"clientId,omitempty"`

	// Welcome payload.
	Ops      []crdt.Op           `json:"ops,omitempty"`
	Presence map[string]Presence `json:"presence,omitempty"`

	// Op payload (a single CRDT mutation).
	Op *crdt.Op `json:"op,omitempty"`

	// Presence payload (the blob for ClientID).
	Data json.RawMessage `json:"data,omitempty"`
}

// Presence is an opaque, app-defined JSON blob describing a participant
// (cursor position, name, colour, selection, ...). roomcast does not
// interpret it; it only stores the latest blob per client and fans it out.
type Presence struct {
	Data json.RawMessage `json:"data"`
}
