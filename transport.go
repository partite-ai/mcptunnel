package mcptunnel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// InstanceTransport is an mcp.Transport carrying one running instance of the
// served server over a mcptunnel.
//
// An mcp.Connection is a single logical connection, so a server serving several
// conversations at once needs one of these per concurrent instance. [Server]
// creates and pools them; a caller driving instances itself can use them
// directly.
type InstanceTransport struct {
	// Client sends responses back to mesh.
	Client *Client

	// Name identifies this instance in logs. It is a pool slot for a stateless
	// server and a conversation id for a stateful one.
	Name string

	// OnIdle, if set, is called when this instance has answered everything it was
	// given. A pool uses it to take the instance back.
	OnIdle func()

	inbox chan *Envelope
	once  sync.Once
}

// NewInstanceTransport returns a transport for one running instance of the
// served server.
func NewInstanceTransport(c *Client, name string) *InstanceTransport {
	return &InstanceTransport{
		Client: c,
		Name:   name,
		inbox:  make(chan *Envelope, 64),
	}
}

func (t *InstanceTransport) logger() *slog.Logger { return t.Client.logger() }

// Deliver hands a queued message to this instance. It does not block: an
// instance whose buffer is full drops the message rather than stalling the
// stream, and mesh redelivers it when the lease expires.
func (t *InstanceTransport) Deliver(env *Envelope) bool {
	t.ensure()
	select {
	case t.inbox <- env:
		return true
	default:
		return false
	}
}

func (t *InstanceTransport) ensure() {
	t.once.Do(func() {
		if t.inbox == nil {
			t.inbox = make(chan *Envelope, 64)
		}
	})
}

// Connect implements mcp.Transport.
func (t *InstanceTransport) Connect(context.Context) (mcp.Connection, error) {
	t.ensure()
	c := &instanceConn{
		transport: t,
		done:      make(chan struct{}),
		pending:   make(map[string]pendingRequest),
		preflight: make(chan jsonrpc.Message, 2),
	}
	if err := c.beginHandshake(); err != nil {
		return nil, err
	}
	return c, nil
}

// handshakeRequestID is the id of the synthetic initialize. It is not a queue
// request id and never reaches mesh.
const handshakeRequestID = "io.partite/tunnel-initialize"

// beginHandshake queues a synthetic initialize for the local server.
//
// The tunnel protocol carries no initialize: a relay declares what it serves when
// it attaches, and 2026-07-28 has no handshake at all. But an mcp.ServerSession is
// a state machine that refuses calls until it has been initialized, so the
// handshake is performed locally, between this connection and the server in the
// same process. Nothing about it crosses the mcptunnel.
func (c *instanceConn) beginHandshake() error {
	id, err := jsonrpc.MakeID(handshakeRequestID)
	if err != nil {
		return fmt.Errorf("building the handshake id: %w", err)
	}

	supported := mcp.SupportedProtocolVersions()
	params, err := json.Marshal(&mcp.InitializeParams{
		ProtocolVersion: supported[len(supported)-1],
		Capabilities:    &mcp.ClientCapabilities{},
		ClientInfo:      &mcp.Implementation{Name: "partite-tunnel", Version: "1"},
	})
	if err != nil {
		return fmt.Errorf("building the handshake params: %w", err)
	}

	c.preflight <- &jsonrpc.Request{ID: id, Method: "initialize", Params: params}
	return nil
}

// instanceConn implements mcp.Connection over the mcptunnel, for one instance.
type instanceConn struct {
	transport *InstanceTransport

	closeOnce sync.Once
	done      chan struct{}

	// preflight holds the local handshake, delivered before any queued message.
	preflight chan jsonrpc.Message

	mu sync.Mutex
	// pending maps a JSON-RPC request id to the queue request id it arrived as,
	// so a reply can be routed back to the right queue entry. The JSON-RPC id
	// belongs to the MCP message; the queue id belongs to the mcptunnel.
	pending map[string]pendingRequest
}

// pendingRequest is a request delivered to this instance and not yet answered.
type pendingRequest struct {
	receipt     string
	stopRenewal func()
}

// renewAt is how often to renew a lease: half of it, so one missed renewal is
// not a lost delivery.
func renewAt(lease time.Duration) time.Duration { return lease / 2 }

func (c *instanceConn) SessionID() string { return c.transport.Name }

func (c *instanceConn) Read(ctx context.Context) (jsonrpc.Message, error) {
	for {
		// The local handshake goes first: the server will not accept a queued call
		// until it has been initialized.
		select {
		case msg := <-c.preflight:
			return msg, nil
		default:
		}

		select {
		case <-c.done:
			return nil, mcp.ErrConnectionClosed
		case <-ctx.Done():
			return nil, ctx.Err()
		case msg := <-c.preflight:
			return msg, nil
		case env := <-c.transport.inbox:
			msg, err := jsonrpc.DecodeMessage(env.Request)
			if err != nil {
				// Skip what we cannot parse rather than killing the instance.
				continue
			}
			if req, ok := msg.(*jsonrpc.Request); ok && req.ID.IsValid() && env.Receipt != "" {
				// Renew the lease while this request is being served, so a slow
				// tool does not have its work handed to another provider. The
				// application never has to know leases exist.
				renewalCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
				go c.renewLease(renewalCtx, env.Receipt, env.Lease())

				c.mu.Lock()
				c.pending[jsonRPCIDKey(req.ID)] = pendingRequest{receipt: env.Receipt, stopRenewal: stop}
				c.mu.Unlock()
			}
			return msg, nil
		}
	}
}

func (c *instanceConn) Write(ctx context.Context, msg jsonrpc.Message) error {
	select {
	case <-c.done:
		return mcp.ErrConnectionClosed
	default:
	}

	// The server's answer to the local handshake stays local. Seeing it is also
	// what tells us the instance is ready for queued work.
	if resp, ok := msg.(*jsonrpc.Response); ok && jsonRPCIDKey(resp.ID) == handshakeRequestID {
		// A request with no id is a notification.
		select {
		case c.preflight <- &jsonrpc.Request{Method: "notifications/initialized"}:
		default:
		}
		return nil
	}

	raw, err := jsonrpc.EncodeMessage(msg)
	if err != nil {
		return fmt.Errorf("encoding outgoing message: %w", err)
	}

	// A response to something mesh queued goes back against its queue id.
	// Anything else is a message the server originated.
	if resp, ok := msg.(*jsonrpc.Response); ok {
		c.mu.Lock()
		p, known := c.pending[jsonRPCIDKey(resp.ID)]
		if known {
			delete(c.pending, jsonRPCIDKey(resp.ID))
		}
		c.mu.Unlock()

		if known {
			p.stopRenewal()
			err := c.transport.Client.SendResponse(ctx, p.receipt, &ResponseEnvelope{Response: raw})
			c.reportIdle()
			return err
		}
	}

	// Anything the server originates has nowhere to go: the tunnel carries work
	// one way and replies back, and mesh takes nothing else. A notification is
	// dropped rather than failed, because a server should not have to know.
	c.transport.logger().Debug("dropping a message the server originated",
		"method", methodOf(msg))
	return nil
}

func methodOf(msg jsonrpc.Message) string {
	if req, ok := msg.(*jsonrpc.Request); ok {
		return req.Method
	}
	return ""
}

// reportIdle tells a pool this instance is free, once nothing is outstanding.
func (c *instanceConn) reportIdle() {
	if c.transport.OnIdle == nil {
		return
	}
	c.mu.Lock()
	outstanding := len(c.pending)
	c.mu.Unlock()
	if outstanding == 0 {
		c.transport.OnIdle()
	}
}

func (c *instanceConn) Close() error {
	c.closeOnce.Do(func() {
		close(c.done)

		// Stop renewing leases for anything still outstanding. Those requests go
		// back to the queue when their current lease expires, which is what
		// should happen: this instance is no longer able to answer them.
		c.mu.Lock()
		pending := c.pending
		c.pending = make(map[string]pendingRequest)
		c.mu.Unlock()
		for _, p := range pending {
			p.stopRenewal()
		}
	})
	return nil
}

// renewLease renews a delivery's lease at half its length until the request is
// answered or the connection closes.
//
// The length is the one mesh granted, not the one this relay asked for: mesh may
// have given something else, and renewing against a longer interval than it
// actually holds would hand the work away mid-call.
func (c *instanceConn) renewLease(ctx context.Context, receipt string, lease time.Duration) {
	interval := renewAt(lease)
	if interval <= 0 {
		return
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.done:
			return
		case <-t.C:
			if err := c.transport.Client.RenewLease(ctx, receipt, lease); err != nil {
				if ctx.Err() != nil || errors.Is(err, ErrDeliveryOver) {
					// Mesh is no longer holding this delivery for us. Another
					// relay has it; there is nothing left to renew.
					return
				}
				// The receipt is a credential, so it is never logged.
				c.transport.Client.logger().Warn("could not renew a delivery's lease", "error", err)
			}
		}
	}
}

// jsonRPCIDKey renders a JSON-RPC id as a map key. Ids may be strings or
// integers, so the raw value is formatted rather than asserted.
func jsonRPCIDKey(id jsonrpc.ID) string { return fmt.Sprintf("%v", id.Raw()) }

// InventoryTools lists the tools a server exposes, by running a client against
// it in memory. This is how a provider fills the tool list in its declaration
// without the caller having to keep one by hand.
func InventoryTools(ctx context.Context, server *mcp.Server) (*Declaration, error) {
	clientTransport, serverTransport := mcp.NewInMemoryTransports()

	serverSession, err := server.Connect(ctx, serverTransport, nil)
	if err != nil {
		return nil, fmt.Errorf("connecting to the server in memory: %w", err)
	}
	defer serverSession.Close()

	client := mcp.NewClient(&mcp.Implementation{Name: "partite-tunnel-inventory", Version: "1"}, nil)
	clientSession, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		return nil, fmt.Errorf("inventorying the server: %w", err)
	}
	defer clientSession.Close()

	var tools []json.RawMessage
	for tool, err := range clientSession.Tools(ctx, nil) {
		if err != nil {
			return nil, fmt.Errorf("listing tools: %w", err)
		}
		raw, err := json.Marshal(tool)
		if err != nil {
			return nil, fmt.Errorf("encoding tool %q: %w", tool.Name, err)
		}
		tools = append(tools, raw)
	}
	return &Declaration{Tools: &DeclaredTools{Tools: tools}}, nil
}
