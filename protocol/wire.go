// Package protocol speaks the Partite MCP tunnel to a mesh.
//
// It does one thing: it keeps a session registered, hands out the tool calls
// mesh has queued, and carries the results back. It does not run them. Nothing
// here starts a server, pools anything, or decides how much work to take on —
// the caller asks for a call when it is ready for one, which is what makes its
// own concurrency the only limit.
//
// See mcp_tunnel_protocol.md in the mesh repository for the protocol itself.
package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// The methods mesh delivers.
const (
	methodCallTool     = "tools/call"
	methodReadResource = "resources/read"
)

// DefaultBaseURL is the Partite cloud endpoint, used when no URL is configured.
const DefaultBaseURL = "https://api.partite.ai"

// Endpoint paths. No identifier appears in any of them: everything that names a
// thing travels in Authorization under its own scheme.
const (
	pathSessions  = "/mcp/tunnel/sessions"
	pathEvents    = "/mcp/tunnel/events"
	pathWork      = "/mcp/tunnel/work"
	pathResponses = "/mcp/tunnel/responses"
	pathLeases    = "/mcp/tunnel/leases"
)

// Authorization schemes.
const (
	schemeBearer  = "Bearer"
	schemeSession = "Session"
	schemeReceipt = "Receipt"
)

// Event names on a session's event stream.
const (
	eventHeartbeat  = "heartbeat"
	eventTerminated = "terminated"
)

// defaultLease is how long mesh is asked to hold a delivery. It is short on
// purpose: a delivery lost between the claim and the read comes back when the
// lease expires, and this client renews while the caller is still working.
const defaultLease = 30 * time.Second

// defaultWait is how long a poll asks mesh to hold the request open with nothing
// to do. Proxies commonly cut an idle connection at around a minute, so this
// stays comfortably inside that.
const defaultWait = 30 * time.Second

// maxBodyBytes bounds what is read from one response, matching the limit mesh
// puts on what it will accept back.
const maxBodyBytes = 4 << 20

// Errors a caller is expected to recognise.
var (
	// ErrUnauthorized reports a tunnel key mesh refused. It is sticky: every
	// later call reports it, because retrying a revoked key only hides why
	// nothing is working.
	ErrUnauthorized = errors.New("mcptunnel: the tunnel key was refused")

	// ErrStopped reports that mesh told this relay to stop. Like a refused key
	// it is sticky, and unlike one it is about this relay rather than its
	// credential.
	ErrStopped = errors.New("mcptunnel: mesh told this relay to stop")

	// ErrDeliveryOver reports that mesh is no longer holding a delivery for us:
	// it was answered, handed back, or given to another relay when the lease
	// lapsed. Stop working on it rather than retrying.
	ErrDeliveryOver = errors.New("mcptunnel: this delivery is over")

	// ErrShuttingDown reports that Shutdown was called, so no further work will
	// be taken. Calls already handed out can still be completed.
	ErrShuttingDown = errors.New("mcptunnel: shutting down")

	// ErrClosed reports that Close was called and the client is finished.
	ErrClosed = errors.New("mcptunnel: closed")

	// ErrTakeInProgress reports a second concurrent [Client.TakeDelivery]. One
	// client asks mesh for work one request at a time, so that a fleet of relays
	// cannot multiply into a connection per worker; serve more at once by taking
	// a call and handing it to a worker, not by taking several at once.
	ErrTakeInProgress = errors.New("mcptunnel: a call is already being taken")
)

// errSessionGone is internal: a session mesh no longer has. Registering another
// is the ordinary recovery, so it never reaches a caller.
var errSessionGone = errors.New("mcptunnel: the session is gone")

// pacedError is mesh asking this relay to wait before trying again.
type pacedError struct {
	what  string
	after time.Duration
}

func (e *pacedError) Error() string {
	return fmt.Sprintf("%s: mesh asked for a pause of %s", e.what, e.after)
}

// statusError is any other answer mesh gave.
type statusError struct {
	what   string
	status int
	body   string
}

func (e *statusError) Error() string {
	if e.body == "" {
		return fmt.Sprintf("%s: mesh returned %d", e.what, e.status)
	}
	return fmt.Sprintf("%s: mesh returned %d: %s", e.what, e.status, e.body)
}

// sessionRequest is the body that registers a relay.
type sessionRequest struct {
	Tools json.RawMessage `json:"tools"`

	// Capabilities are the fronted server's capabilities. A relay that declares
	// resources is given resource reads as well as tool calls.
	Capabilities json.RawMessage `json:"capabilities,omitempty"`

	ClientInfo *relayInfo `json:"client_info,omitempty"`

	// PreviousSessionToken is a live session this one replaces, so a relay whose
	// tool list changed leaves no moment where mesh believes nothing is there.
	PreviousSessionToken string `json:"previous_session_token,omitempty"`
}

// relayInfo names this relay for an operator reading a list of them. Nothing
// routes on it.
type relayInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

type sessionResponse struct {
	SessionToken        string `json:"session_token"`
	HeartbeatIntervalMS int64  `json:"heartbeat_interval_ms"`
}

// envelope is one message travelling from mesh to this relay.
type envelope struct {
	Receipt        string          `json:"receipt"`
	ConversationID string          `json:"conversation_id"`
	LeaseMS        int64           `json:"lease_ms"`
	Request        json.RawMessage `json:"request"`
}

func (e *envelope) lease() time.Duration {
	if e.LeaseMS <= 0 {
		return defaultLease
	}
	return time.Duration(e.LeaseMS) * time.Millisecond
}

type responseBody struct {
	Response json.RawMessage `json:"response"`
}

// credentialKind is what a request presented, which is what decides how to read
// a refusal.
//
// The same status means different things depending on what was being checked. A
// 401 against a tunnel key is a dead credential; against a session token it is
// an ended session. Against a receipt it is neither — mesh answers a receipt it
// is not holding with 409 — so a 401 or 403 there is something between us and
// mesh rather than mesh refusing us, and is worth another attempt.
type credentialKind int

const (
	credentialTunnelKey credentialKind = iota
	credentialSession
	credentialReceipt
)

// errorFromStatus turns a response mesh will not act on into an error.
//
// The split that matters is permanent against recoverable. A refused key and a
// stop are about this relay and will say the same thing for ever; everything
// else is worth another attempt.
func errorFromStatus(what string, resp *http.Response, presented credentialKind) error {
	body := readBodyText(resp)

	switch resp.StatusCode {
	case http.StatusUnauthorized:
		switch presented {
		case credentialTunnelKey:
			return fmt.Errorf("%w: %s: %s", ErrUnauthorized, what, body)
		case credentialSession:
			return errSessionGone
		}
	case http.StatusForbidden:
		// Only mesh refuses a key or a session this way. On a receipt endpoint
		// mesh has no reason to, so something else in the path is answering, and
		// stopping the relay over a misconfigured hop would be wrong.
		if presented != credentialReceipt {
			return fmt.Errorf("%w: %s: %s", ErrStopped, what, body)
		}
	case http.StatusConflict:
		if presented == credentialReceipt {
			return ErrDeliveryOver
		}
	case http.StatusTooManyRequests:
		return &pacedError{what: what, after: retryAfter(resp)}
	case http.StatusRequestEntityTooLarge, http.StatusBadRequest:
		// Mesh will never accept this body, however many times it is sent.
		return &bodyRejectedError{what: what, status: resp.StatusCode, body: body}
	}
	return &statusError{what: what, status: resp.StatusCode, body: body}
}

// bodyRejectedError is mesh refusing a body rather than the relay: too large, or
// malformed. Sending the same thing again cannot help, so a caller substitutes
// something smaller or gives up.
type bodyRejectedError struct {
	what   string
	status int
	body   string
}

func (e *bodyRejectedError) Error() string {
	return fmt.Sprintf("%s: mesh rejected the body with %d: %s", e.what, e.status, e.body)
}

// tooLarge reports whether mesh refused a body for its size.
func (e *bodyRejectedError) tooLarge() bool {
	return e.status == http.StatusRequestEntityTooLarge
}

// retryAfter reads how long mesh asked this relay to wait. Only the
// delta-seconds form is read: mesh states an interval, and a date would need a
// trusted clock at both ends to mean the same thing.
func retryAfter(resp *http.Response) time.Duration {
	const fallback = 5 * time.Second

	value := strings.TrimSpace(resp.Header.Get("Retry-After"))
	if value == "" {
		return fallback
	}
	seconds, err := strconv.Atoi(value)
	if err != nil || seconds < 0 {
		return fallback
	}
	return min(time.Duration(seconds)*time.Second, time.Hour)
}

// permanent reports whether an error will say the same thing however many times it
// is tried, so the client stops rather than looping.
func permanent(err error) bool {
	return errors.Is(err, ErrUnauthorized) || errors.Is(err, ErrStopped)
}
