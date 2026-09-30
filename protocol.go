// Package mcptunnel implements the Partite MCP tunnel protocol.
//
// A tunnel lets an MCP server behind a firewall serve a mesh without exposing an
// inbound endpoint. The relay makes outbound connections and pulls work down
// them; nothing dials the server. A call to an offline relay waits in the queue
// rather than failing, and the agent run suspends until a response arrives.
//
// See mcp_tunnel_protocol.md in the mesh repository for the protocol.
package mcptunnel

import (
	"encoding/json"
	"time"
)

// DefaultBaseURL is the Partite cloud endpoint, used when no URL is configured.
const DefaultBaseURL = "https://api.partite.ai"

// DefaultLease is how long mesh holds a delivered message for this relay before
// offering it to another one.
//
// It is short deliberately. A message can be lost between mesh claiming it and
// the relay reading it, and the lease is what bounds that: the delivery returns
// to the queue when it expires. A relay renews while it works, so slow tools do
// not need a long one.
const DefaultLease = 30 * time.Second

// DefaultWait is how long a poll asks mesh to hold the request open before
// reporting that there is nothing to do.
//
// The practical limit is whatever sits between the relay and mesh: proxies
// commonly cut idle connections at around a minute, and a poll with no work
// sends nothing that would stop that.
const DefaultWait = 30 * time.Second

// Declaration is what a relay serves, as the fronted server reports it.
//
// It is required. Mesh offers these tools to agents while the relay is
// disconnected — which is what lets a call be queued for a relay that is not
// there — so a relay that registered without declaring would leave mesh with
// nothing to queue against. An empty list is a fine answer.
type Declaration struct {
	Tools *DeclaredTools `json:"tools"`
}

// DeclaredTools mirrors an MCP tools/list result so a declaration can carry one
// verbatim.
type DeclaredTools struct {
	Tools []json.RawMessage `json:"tools"`
}

// ClientInfo names the relay for an operator reading a list of them. Nothing
// routes on it.
type ClientInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// sessionRequest is the body that creates a session.
type sessionRequest struct {
	Tools      *DeclaredTools `json:"tools"`
	ClientInfo *ClientInfo    `json:"client_info,omitempty"`

	// PreviousSessionToken is a live session this one replaces, so a relay whose
	// tool list changed does not leave a gap where mesh believes nothing is
	// there. It is not for reconnecting after a restart: a relay that restarted
	// has no live session to replace.
	PreviousSessionToken string `json:"previous_session_token,omitempty"`
}

// sessionResponse is what creating a session returns.
type sessionResponse struct {
	SessionToken        string `json:"session_token"`
	HeartbeatIntervalMS int64  `json:"heartbeat_interval_ms"`
}

// Envelope is one message travelling from mesh to a relay.
type Envelope struct {
	// Receipt authorizes ending this delivery, and nothing else. Mesh mints it
	// fresh each time a message is delivered, so a relay whose lease expired
	// holds a receipt that no longer matches and cannot answer a message another
	// relay has since taken.
	//
	// It is a credential, and it is why answering needs no session token: one
	// that ended while a slow tool was running cannot strand the work. Never log
	// it.
	Receipt string `json:"receipt"`

	// ConversationID is the conversation whose run produced this message.
	//
	// It is informational. Mesh never reads it back, and a relay uses it only to
	// tell running instances apart, which it does only for a target that holds
	// state. Nothing announces that a conversation has ended, so a relay reclaims
	// what it holds on its own idle timeout.
	ConversationID string `json:"conversation_id,omitempty"`

	// LeaseMS is how long mesh holds this delivery. Mesh's own clock started
	// slightly earlier, so the relay treats it as running from the moment the
	// response arrived, which errs on the safe side.
	LeaseMS int64 `json:"lease_ms"`

	// Headers carry what MCP defines and the JSON-RPC request alone cannot
	// express. This is the one place the protocol crosses a firewall, so a relay
	// treats them as it would any other untrusted input.
	Headers map[string][]string `json:"headers,omitempty"`

	// Request is the JSON-RPC request to serve. Only requests are delivered.
	Request json.RawMessage `json:"request"`
}

// Lease reports how long mesh said this delivery is held for.
func (e *Envelope) Lease() time.Duration {
	if e.LeaseMS <= 0 {
		return DefaultLease
	}
	return time.Duration(e.LeaseMS) * time.Millisecond
}

// ResponseEnvelope is a relay's reply to a delivered request.
//
// The reply is the JSON-RPC message and nothing else. The headers on the way in
// carry what MCP defines and the message cannot express; on the way back there
// is nothing of the kind, so there is nowhere for one to be lost.
type ResponseEnvelope struct {
	Response json.RawMessage `json:"response"`
}

// Event names on a session's event stream.
const (
	EventHeartbeat  = "heartbeat"
	EventTerminated = "terminated"
)

// Endpoint paths. No identifier appears in any of them: everything that names a
// thing travels in Authorization under its own scheme.
const (
	PathSessions  = "/mcp/tunnel/sessions"
	PathEvents    = "/mcp/tunnel/events"
	PathWork      = "/mcp/tunnel/work"
	PathResponses = "/mcp/tunnel/responses"
	PathLeases    = "/mcp/tunnel/leases"
)

// Authorization schemes.
const (
	SchemeBearer  = "Bearer"
	SchemeSession = "Session"
	SchemeReceipt = "Receipt"
)
