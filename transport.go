// Package mcptunnel serves an MCP server over a Partite tunnel.
//
// A Go program that already builds an [mcp.Server] needs nothing on the network
// to put it behind a mesh. [NewTransport] turns a [protocol.Client] into an
// [mcp.Transport], so the server is run the way any other transport runs it:
//
//	tunnel := protocol.NewClient(meshURL, token)
//	defer tunnel.Close(context.Background())
//
//	if err := server.Run(ctx, mcptunnel.NewTransport(tunnel)); err != nil {
//		log.Fatal(err)
//	}
//
// The transport is the client half of MCP as the tunnel sees it: it asks the
// server what it serves and declares that to mesh, then hands down the calls
// mesh queues and returns what the server answers. Nothing is pooled and no
// process is started, because the server is already here.
//
// For an MCP server this program does not host — one behind an HTTP endpoint, or
// one to launch as a child — use the relay package instead.
package mcptunnel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/partite-ai/mcptunnel/protocol"
)

// requestProtocolVersion is the MCP version this transport claims on every
// request.
//
// From 2026-07-28 a request carrying its own version, client info and
// capabilities in _meta needs no initialize handshake, which is what lets a
// tunnel deliver one call at a time to a server it has never greeted.
//
// It is the newest version the SDK supports, so it moves with the SDK and is
// supported by the server this transport is given: the two are the same package
// in the same binary. The exception is a server narrowed by
// [mcp.ServerOptions.SupportedProtocolVersions] to versions that exclude it,
// which answers every call with an unsupported-version error.
func requestProtocolVersion() string {
	// Newest first.
	return mcp.SupportedProtocolVersions()[0]
}

// DefaultMaxConcurrent is how many calls a transport serves at once.
const DefaultMaxConcurrent = 8

// answerTimeout is how long returning one answer to mesh may take.
//
// Returning a result keeps trying until mesh has it, because work done for
// nothing is the one thing worth avoiding here. That has to stop somewhere: a
// mesh that is unreachable would otherwise hold a write open for as long as the
// connection lives, and the lease lapsing hands the call to another relay long
// before then.
const answerTimeout = 30 * time.Second

// Transport serves one MCP server's tools over a Partite tunnel.
type Transport struct {
	client        *protocol.Client
	clientInfo    *mcp.Implementation
	maxConcurrent int
}

// Option changes how a transport serves.
type Option func(*Transport)

// WithMaxConcurrent sets how many calls are served at once.
//
// The transport asks mesh for a call only when it is under this many, so the
// limit is also what stops it claiming work it has nowhere to run.
func WithMaxConcurrent(n int) Option {
	return func(t *Transport) {
		if n > 0 {
			t.maxConcurrent = n
		}
	}
}

// WithClientInfo names this relay to the server it fronts.
func WithClientInfo(name, version string) Option {
	return func(t *Transport) { t.clientInfo = &mcp.Implementation{Name: name, Version: version} }
}

// NewTransport returns a transport that serves an MCP server over client.
//
// The caller keeps the client: closing the transport ends the session with the
// server, and closing the client is what tells mesh this relay has gone.
func NewTransport(client *protocol.Client, opts ...Option) *Transport {
	t := &Transport{
		client:        client,
		clientInfo:    &mcp.Implementation{Name: "mcptunnel", Version: "0.1.0"},
		maxConcurrent: DefaultMaxConcurrent,
	}
	for _, opt := range opts {
		opt(t)
	}
	return t
}

// Connect implements [mcp.Transport].
func (t *Transport) Connect(context.Context) (mcp.Connection, error) {
	lifetime, stop := context.WithCancel(context.Background())

	c := &connection{
		client:      t.client,
		clientInfo:  t.clientInfo,
		lifetime:    lifetime,
		stop:        stop,
		calls:       make(chan *protocol.Delivery),
		toServer:    make(chan jsonrpc.Message, 8),
		slots:       make(chan struct{}, t.maxConcurrent),
		serving:     make(map[string]*protocol.Delivery),
		listing:     make(map[string]bool),
		discovering: make(map[string]bool),
		takerDone:   make(chan struct{}),
	}

	// Ask to hear about tool list changes before asking what the list is, so a
	// change between the two is not missed. Both are queued rather than sent:
	// the SDK reads them from this connection as it would from any other.
	if err := c.askToWatchTools(); err != nil {
		stop()
		return nil, err
	}
	// The capabilities say whether mesh may send resource reads. The tool list
	// is asked for once they are in, so both reach mesh in the first
	// declaration and the relay registers once.
	if err := c.askForCapabilities(); err != nil {
		stop()
		return nil, err
	}

	go c.takeCalls()
	return c, nil
}

// connection is one MCP session carried over a tunnel.
type connection struct {
	client     *protocol.Client
	clientInfo *mcp.Implementation

	lifetime context.Context
	stop     context.CancelFunc

	// calls carries work from the taker to Read.
	calls chan *protocol.Delivery

	// toServer carries everything Read returns that is not a delivered call: the
	// requests this transport originates, and the refusals it owes the server.
	toServer chan jsonrpc.Message

	// slots bounds the calls in flight. The taker holds one from before it asks
	// mesh for work until the answer has gone back, so a call is never claimed
	// with nowhere to run.
	slots chan struct{}

	mu          sync.Mutex
	nextID      int64
	serving     map[string]*protocol.Delivery
	listing     map[string]bool
	discovering map[string]bool

	takerDone chan struct{}

	// stopped is why reading ended. It is set once, before closing lifetime's
	// work, and Read reports it rather than a bare end of file.
	stoppedOnce sync.Once
	stopped     error

	closeOnce sync.Once
}

// Read implements [mcp.Connection]. It is called from one goroutine.
func (c *connection) Read(ctx context.Context) (jsonrpc.Message, error) {
	select {
	case msg := <-c.toServer:
		return msg, nil
	case call := <-c.calls:
		return c.callRequest(call)
	case <-c.lifetime.Done():
		return nil, c.stoppedWith()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Write implements [mcp.Connection]. The SDK may call it concurrently.
func (c *connection) Write(ctx context.Context, msg jsonrpc.Message) error {
	switch m := msg.(type) {
	case *jsonrpc.Response:
		return c.answered(ctx, m)
	case *jsonrpc.Request:
		if m.IsCall() {
			// The server is asking something of its client. From 2026-07-28 it
			// has no way to: what sampling and elicitation were is now an input
			// request carried in the result, and the SDK refuses the old calls
			// before they reach a transport. This is the guard for a server that
			// sends one anyway, where silence would hang it until it gave up.
			return c.refuse(m)
		}
		return c.notified(m)
	}
	return nil
}

// Close implements [mcp.Connection].
func (c *connection) Close() error {
	c.closeOnce.Do(func() {
		c.endWith(io.EOF)
		<-c.takerDone

		// Hand back whatever was still being served. The answers are not coming
		// now, and mesh would otherwise wait out each lease before offering the
		// work to another relay.
		c.mu.Lock()
		unfinished := make([]*protocol.Delivery, 0, len(c.serving))
		for id, call := range c.serving {
			unfinished = append(unfinished, call)
			delete(c.serving, id)
		}
		c.mu.Unlock()

		for _, call := range unfinished {
			call.Close()
		}
	})
	return nil
}

// SessionID implements [mcp.Connection]. A tunnel has no session of its own: the
// session mesh knows about belongs to the client this transport was given.
func (c *connection) SessionID() string { return "" }

// takeCalls asks mesh for work, one call at a time.
//
// It takes a slot first, so the transport never holds a call it cannot put in
// front of the server, and it is the only caller of TakeDelivery, which allows
// one at a time.
func (c *connection) takeCalls() {
	defer close(c.takerDone)

	for {
		select {
		case c.slots <- struct{}{}:
		case <-c.lifetime.Done():
			return
		}

		call, err := c.client.TakeDelivery(c.lifetime)
		if err != nil {
			<-c.slots
			if c.lifetime.Err() == nil {
				c.endWith(err)
			}
			return
		}

		select {
		case c.calls <- call:
		case <-c.lifetime.Done():
			call.Close()
			<-c.slots
			return
		}
	}
}

// askForTools queues a tools/list for the server to answer.
func (c *connection) askForTools() error {
	id, raw := c.takeID()

	c.mu.Lock()
	c.listing[raw] = true
	c.mu.Unlock()

	params, err := json.Marshal(struct {
		Meta mcp.Meta `json:"_meta"`
	}{Meta: c.requestMeta(nil)})
	if err != nil {
		return fmt.Errorf("mcptunnel: encoding a tool list request: %w", err)
	}
	return c.ask(&jsonrpc.Request{ID: id, Method: "tools/list", Params: params})
}

// askForCapabilities queues a server/discover, whose answer carries the
// server's capabilities.
func (c *connection) askForCapabilities() error {
	id, raw := c.takeID()

	c.mu.Lock()
	c.discovering[raw] = true
	c.mu.Unlock()

	params, err := json.Marshal(&mcp.DiscoverParams{Meta: c.requestMeta(nil)})
	if err != nil {
		return fmt.Errorf("mcptunnel: encoding a discover request: %w", err)
	}
	return c.ask(&jsonrpc.Request{ID: id, Method: "server/discover", Params: params})
}

// askToWatchTools subscribes to the notification that says the tool list moved.
//
// Without it a server has nowhere to send one: this protocol has no standing
// session, so a server tells only the clients that asked.
func (c *connection) askToWatchTools() error {
	id, _ := c.takeID()

	params, err := json.Marshal(&mcp.SubscriptionsListenParams{
		Meta:          mcp.Meta(c.requestMeta(nil)),
		Notifications: &mcp.NotificationSubscriptions{ToolsListChanged: true},
	})
	if err != nil {
		return fmt.Errorf("mcptunnel: encoding a subscription request: %w", err)
	}
	// The answer is of no interest: either the server starts sending
	// notifications or it does not, and a server that cannot is not broken.
	return c.ask(&jsonrpc.Request{ID: id, Method: "subscriptions/listen", Params: params})
}

// ask queues a request for the server to answer.
func (c *connection) ask(req *jsonrpc.Request) error {
	select {
	case c.toServer <- req:
		return nil
	default:
		// The queue carries only this transport's own small traffic, so a full
		// one means something is very wrong rather than merely busy.
		return errors.New("mcptunnel: too many requests are waiting for the MCP server")
	}
}

// callRequest turns a delivered call or read into the request the server will
// answer.
func (c *connection) callRequest(call *protocol.Delivery) (jsonrpc.Message, error) {
	id, raw := c.takeID()

	var method string
	var params any
	if call.Read != nil {
		read := *call.Read.Params
		read.Meta = c.requestMeta(call.Read.Params.Meta)
		method, params = "resources/read", &read
	} else {
		toolCall := *call.Call.Params
		toolCall.Meta = c.requestMeta(call.Call.Params.Meta)
		method, params = "tools/call", &toolCall
	}

	encoded, err := json.Marshal(params)
	if err != nil {
		// Nothing can serve this, so end the delivery rather than leaving mesh
		// to wait out the lease, and carry on.
		call.Close()
		<-c.slots
		return nil, fmt.Errorf("mcptunnel: encoding a delivered call: %w", err)
	}

	c.mu.Lock()
	c.serving[raw] = call
	c.mu.Unlock()

	return &jsonrpc.Request{ID: id, Method: method, Params: encoded}, nil
}

// requestMeta is the _meta a request carries, which is what lets a server serve
// it without an initialize handshake.
//
// Whatever mesh sent travels alongside: the engine and the MCP server agree
// between themselves what is in there, and this transport only adds to it.
func (c *connection) requestMeta(delivered mcp.Meta) mcp.Meta {
	meta := maps.Clone(delivered)
	if meta == nil {
		meta = mcp.Meta{}
	}
	meta[mcp.MetaKeyProtocolVersion] = requestProtocolVersion()
	// Required, and empty: a tunnel offers a server nothing to call back on.
	meta[mcp.MetaKeyClientCapabilities] = map[string]any{}
	if c.clientInfo != nil {
		meta[mcp.MetaKeyClientInfo] = c.clientInfo
	}
	return meta
}

// answered takes one reply from the server.
func (c *connection) answered(ctx context.Context, resp *jsonrpc.Response) error {
	raw := resp.ID.Raw()
	key := fmt.Sprint(raw)

	c.mu.Lock()
	call, isCall := c.serving[key]
	delete(c.serving, key)
	wasListing := c.listing[key]
	delete(c.listing, key)
	wasDiscovering := c.discovering[key]
	delete(c.discovering, key)
	c.mu.Unlock()

	switch {
	case isCall:
		defer func() { <-c.slots }()
		return c.endDelivery(ctx, call, resp)
	case wasListing:
		return c.declare(resp)
	case wasDiscovering:
		c.declareCapabilities(resp)
		// The tool list has to reach mesh before anything can be queued
		// against it.
		return c.askForTools()
	default:
		// A reply to something nobody is waiting for. There is nowhere to put it
		// and nothing it can break.
		return nil
	}
}

// endDelivery answers the delivery a reply belongs to.
func (c *connection) endDelivery(ctx context.Context, call *protocol.Delivery, resp *jsonrpc.Response) error {
	defer call.Close()

	// The result exists whatever is happening to the connection it came over, so
	// returning it gets a context of its own rather than the one the SDK is
	// writing with. Dropping it would make the server do the work twice: mesh
	// hands the call to another relay once the lease lapses.
	ctx, done := context.WithTimeout(context.WithoutCancel(ctx), answerTimeout)
	defer done()

	if resp.Error != nil {
		var refusal *jsonrpc.Error
		if errors.As(resp.Error, &refusal) {
			return call.Fail(ctx, refusal)
		}
		return call.Fail(ctx, &jsonrpc.Error{
			Code:    jsonrpc.CodeInternalError,
			Message: resp.Error.Error(),
		})
	}

	unreadable := func(err error) error {
		return call.Fail(ctx, &jsonrpc.Error{
			Code:    jsonrpc.CodeInternalError,
			Message: fmt.Sprintf("the MCP server's result could not be read: %s", err),
		})
	}
	if call.Read != nil {
		var result mcp.ReadResourceResult
		if err := json.Unmarshal(resp.Result, &result); err != nil {
			return unreadable(err)
		}
		return call.CompleteRead(ctx, &result)
	}
	var result mcp.CallToolResult
	if err := json.Unmarshal(resp.Result, &result); err != nil {
		return unreadable(err)
	}
	return call.Complete(ctx, &result)
}

// declareCapabilities tells mesh what the server can do. A server that does not
// answer server/discover declares nothing, and is given tool calls only.
func (c *connection) declareCapabilities(resp *jsonrpc.Response) {
	if resp.Error != nil {
		return
	}
	var discovered mcp.DiscoverResult
	if err := json.Unmarshal(resp.Result, &discovered); err != nil {
		return
	}
	c.client.SetCapabilities(discovered.Capabilities)
}

// declare tells mesh what the server serves.
func (c *connection) declare(resp *jsonrpc.Response) error {
	if resp.Error != nil {
		return fmt.Errorf("mcptunnel: the MCP server would not list its tools: %w", resp.Error)
	}

	var listed mcp.ListToolsResult
	if err := json.Unmarshal(resp.Result, &listed); err != nil {
		return fmt.Errorf("mcptunnel: reading the MCP server's tool list: %w", err)
	}

	// A paginated list would need the next page before declaring, and nothing
	// that serves a tunnel has enough tools for that. Declaring the first page
	// would quietly hide the rest, so say so instead.
	if listed.NextCursor != "" {
		return errors.New("mcptunnel: this MCP server returns its tools in pages, which a tunnel cannot declare")
	}

	c.client.SetTools(listed.Tools)
	return nil
}

// notified takes a notification from the server.
func (c *connection) notified(req *jsonrpc.Request) error {
	if req.Method != "notifications/tools/list_changed" {
		return nil
	}
	// The notification says the list moved but not what it moved to, so ask.
	return c.askForTools()
}

// refuse answers a call the server made on its client.
func (c *connection) refuse(req *jsonrpc.Request) error {
	refusal := &jsonrpc.Response{
		ID: req.ID,
		Error: &jsonrpc.Error{
			Code:    jsonrpc.CodeMethodNotFound,
			Message: fmt.Sprintf("%q cannot be served over a tunnel: there is no MCP client on this end", req.Method),
		},
	}

	select {
	case c.toServer <- refusal:
		return nil
	case <-c.lifetime.Done():
		return c.stoppedWith()
	}
}

// takeID returns the next request id, and the key it is recorded under.
func (c *connection) takeID() (jsonrpc.ID, string) {
	c.mu.Lock()
	c.nextID++
	n := c.nextID
	c.mu.Unlock()

	// Ids are this transport's own. The ids mesh delivered stay with the
	// deliveries they belong to, where protocol pairs them with their answers.
	id, _ := jsonrpc.MakeID(float64(n))
	return id, fmt.Sprint(id.Raw())
}

// endWith records why reading stopped and wakes everything waiting.
func (c *connection) endWith(err error) {
	c.stoppedOnce.Do(func() {
		c.stopped = err
		c.stop()
	})
}

func (c *connection) stoppedWith() error {
	if c.stopped != nil {
		return c.stopped
	}
	return io.EOF
}
