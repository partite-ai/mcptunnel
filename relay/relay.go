// Package relay serves a tunnel's tool calls from a local MCP server.
//
// The [protocol] package carries calls from mesh and answers back. This package
// is what runs them: it connects to the MCP server being fronted, decides which
// connection serves which call, and answers every call it takes.
//
// A relay makes each call again through an MCP client of its own rather than
// forwarding the bytes it was sent. Everything a transport owns — the handshake,
// the protocol version, the session id, cancellation — then belongs to the MCP
// client, and the same dispatch serves an HTTP endpoint, a spawned child and an
// in-process server without knowing which it has.
package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/partite-ai/mcp-lite/client"
	"github.com/partite-ai/mcptunnel/protocol"
)

const (
	// DefaultWorkers is how many calls a stateless relay serves at once.
	DefaultWorkers = 8

	// DefaultIdleTimeout is how long a connection to the MCP server is kept
	// after the last call it served.
	DefaultIdleTimeout = 10 * time.Minute

	// DefaultShutdownGrace is how long the calls already running are given to
	// finish once a relay has stopped taking new ones.
	DefaultShutdownGrace = 30 * time.Second

	// DefaultCallTimeout is how long one tool call may run before the relay gives
	// up on it. It is what stops a server that never answers from holding a
	// worker for the life of the process.
	DefaultCallTimeout = 2 * time.Minute

	// DefaultConnectTimeout is how long opening a connection to the MCP server
	// may take, handshake included. Connecting is not the slow part of anything,
	// and a server that accepts and then says nothing would otherwise hang the
	// relay at startup with no sign of why.
	DefaultConnectTimeout = 30 * time.Second
)

// How long to wait before asking mesh for work again after a failure that says
// nothing about when to retry. It grows with each failure in a row, so a mesh
// that is down is not polled at a steady 1 Hz by every relay there is.
const (
	minTakeRetryPause = time.Second
	maxTakeRetryPause = time.Minute
)

// Relay serves a tunnel's tool calls from one MCP server.
type Relay struct {
	// tunnel carries calls from mesh. The caller opened it and the caller closes
	// it: a relay cannot recover from a refused credential, so owning the client
	// would gain it nothing.
	tunnel *protocol.Client

	dial       Dial
	clientInfo *mcp.Implementation
	logger     *slog.Logger

	workers        int
	stateful       bool
	idleTimeout    time.Duration
	shutdownGrace  time.Duration
	callTimeout    time.Duration
	connectTimeout time.Duration

	// toolListChanges says an MCP server has reported its tool list moved, for
	// the one goroutine that re-lists and tells mesh.
	toolListChanges chan struct{}
}

// Option changes how a relay serves. Options are given to [New]; a running relay
// has nothing to adjust.
type Option func(*Relay)

// WithWorkers sets how many calls a stateless relay serves at once. Each worker
// holds its own connection to the MCP server, so this is also how many
// connections there are.
//
// It does nothing for a stateful relay, where a conversation gets a connection
// of its own and the number of live conversations is what decides.
func WithWorkers(n int) Option {
	return func(r *Relay) {
		if n > 0 {
			r.workers = n
		}
	}
}

// WithStateful says the MCP server keeps state per conversation, so every call
// in a conversation has to reach the same connection.
//
// Conversations are told apart by the id mesh sends, which it describes as
// informational and does not promise. Calls that arrive without one all share a
// connection and run one at a time, which is the safe reading of "no idea which
// conversation this is" but is worth knowing before blaming the relay for
// serialising.
func WithStateful() Option {
	return func(r *Relay) { r.stateful = true }
}

// WithIdleTimeout sets how long a connection to the MCP server is kept after the
// last call it served.
func WithIdleTimeout(d time.Duration) Option {
	return func(r *Relay) {
		if d > 0 {
			r.idleTimeout = d
		}
	}
}

// WithShutdownGrace sets how long a relay that has stopped taking calls waits
// for the work it already has. What does not finish in time is handed back for
// mesh to deliver again.
//
// Closing the connections to the MCP server happens inside this window too, and
// for a spawned child that can mean the whole of its termination — stdin closed,
// then SIGTERM, then SIGKILL — so leave room for both.
func WithShutdownGrace(d time.Duration) Option {
	return func(r *Relay) {
		if d > 0 {
			r.shutdownGrace = d
		}
	}
}

// WithCallTimeout sets how long one tool call may run before the relay gives up
// on it, answers the run with an error and replaces the connection.
//
// This is the only thing bounding a call. Mesh renews the lease for as long as
// the work is in hand, so without it one tool that never returns takes a worker
// out of service permanently, and enough of them stop the relay serving while it
// still looks healthy. A zero or negative value turns it off, which is worth
// doing only if something downstream has its own bound.
func WithCallTimeout(d time.Duration) Option {
	return func(r *Relay) { r.callTimeout = d }
}

// WithConnectTimeout sets how long opening a connection to the MCP server may
// take, handshake included.
func WithConnectTimeout(d time.Duration) Option {
	return func(r *Relay) {
		if d > 0 {
			r.connectTimeout = d
		}
	}
}

// WithClientInfo names this relay to the MCP server it fronts.
func WithClientInfo(name, version string) Option {
	return func(r *Relay) { r.clientInfo = &mcp.Implementation{Name: name, Version: version} }
}

// WithLogger sets where a relay reports what it could not do.
func WithLogger(l *slog.Logger) Option {
	return func(r *Relay) {
		if l != nil {
			r.logger = l
		}
	}
}

// New builds a relay that serves tunnel's calls from the MCP server dial reaches.
func New(tunnel *protocol.Client, dial Dial, opts ...Option) *Relay {
	r := &Relay{
		tunnel:          tunnel,
		dial:            dial,
		clientInfo:      &mcp.Implementation{Name: "mcptunnel-relay", Version: "0.1.0"},
		logger:          slog.Default(),
		workers:         DefaultWorkers,
		idleTimeout:     DefaultIdleTimeout,
		shutdownGrace:   DefaultShutdownGrace,
		callTimeout:     DefaultCallTimeout,
		connectTimeout:  DefaultConnectTimeout,
		toolListChanges: make(chan struct{}, 1),
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// Run serves calls until ctx is done or mesh refuses this relay.
//
// It starts by listing the MCP server's tools, because mesh will not send a call
// for a tool the relay has not declared. A server that cannot be reached at
// startup fails here rather than registering a relay that serves nothing.
//
// The order on the way out matters. Taking stops first, so nothing new is
// claimed. The workers then get the shutdown grace to finish the calls they
// hold, which beats making mesh deliver them again. Only when that runs out is
// the work in flight cancelled, and a cancelled call is handed back rather than
// answered, so nothing is lost either way.
func (r *Relay) Run(ctx context.Context) error {
	tools, capabilities, err := r.toolList(ctx)
	if err != nil {
		return err
	}
	r.tunnel.SetCapabilities(capabilities)
	r.tunnel.SetTools(tools)

	// Calls get a context of their own, outliving ctx, so that cancelling ctx
	// stops this relay taking work without killing the work it already has.
	callCtx, cancelCalls := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelCalls()

	// Re-listing tools stops when taking does. A declaration that reaches mesh
	// after this relay has stopped asking for work changes nothing.
	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()

	watchFinished := make(chan struct{})
	go func() {
		defer close(watchFinished)
		r.watchToolList(watchCtx)
	}()

	dispatch := r.newDispatcher(callCtx)
	err = r.takeCalls(ctx, dispatch)

	dispatch.stopAccepting()
	if !finishedWithin(dispatch, r.shutdownGrace) {
		r.logger.Warn("giving up on the calls still running", "grace", r.shutdownGrace)
		cancelCalls()
		dispatch.wait()
	}

	cancelWatch()
	<-watchFinished
	return err
}

// takeCalls is the one goroutine that asks mesh for work.
//
// There is one because a [protocol.Client] allows one take at a time, so a fleet
// of workers cannot each open a poll of their own, and because one place that
// fetches makes stopping, and saying why, a single decision.
//
// It takes nothing it cannot hand straight to a worker: dispatch blocks until one
// will take the call, and until it returns no further work is claimed. That is
// the whole of this relay's backpressure, and it is why a relay cannot sit on
// leases for work it has nowhere to run.
//
// Whether a failure is worth retrying is [protocol.Client.Failed]'s answer
// rather than this function's. A refused key and a declaration mesh will not
// take both end here as a returned error, by that route.
func (r *Relay) takeCalls(ctx context.Context, dispatch dispatcher) error {
	failures := 0
	for {
		call, err := r.tunnel.TakeDelivery(ctx)
		switch {
		case err == nil:
			failures = 0
		case ctx.Err() != nil:
			return nil
		case errors.Is(err, protocol.ErrShuttingDown), errors.Is(err, protocol.ErrClosed):
			// Somebody else closed the tunnel client, which is a request to stop.
			return nil
		case errors.Is(err, protocol.ErrTakeInProgress):
			return fmt.Errorf("relay: more than one goroutine is taking calls: %w", err)
		default:
			// The client knows whether it can ever work again: a refused
			// credential, a declaration mesh will not take. Asking it beats
			// guessing from the error, and waiting out a failure that can never
			// clear would leave a relay that looks healthy and serves nothing.
			if failed := r.tunnel.Failed(); failed != nil {
				return failed
			}
			failures++
			pause := takeRetryPause(failures)
			r.logger.Warn("asking mesh for work failed", "error", err, "retryingIn", pause)
			select {
			case <-time.After(pause):
				continue
			case <-ctx.Done():
				return nil
			}
		}

		if err := dispatch.dispatch(ctx, call); err != nil {
			// Nothing will serve this now, so give it back for mesh to deliver
			// again rather than holding the lease out.
			call.Close()
			return nil
		}
	}
}

// takeRetryPause is how long to wait after failures failures in a row.
//
// It doubles up to a cap, and half of it is random so that a fleet of relays
// that all lost mesh at the same moment does not come back in step.
func takeRetryPause(failures int) time.Duration {
	pause := minTakeRetryPause << min(failures-1, 8)
	if pause > maxTakeRetryPause || pause <= 0 {
		pause = maxTakeRetryPause
	}
	return pause/2 + time.Duration(rand.Int64N(int64(pause/2)))
}

// toolList asks the MCP server being fronted what it serves.
//
// It connects, lists and disconnects, so listing never disturbs a connection
// that is serving a call. Connecting carries its own deadline and listing gets
// the same allowance again: a server that completes the handshake and then says
// nothing would otherwise hang a relay at startup with no sign of why.
func (r *Relay) toolList(ctx context.Context) ([]*mcp.Tool, *mcp.ServerCapabilities, error) {
	session, err := r.connectToList(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer session.Close()

	if r.connectTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.connectTimeout)
		defer cancel()
	}
	tools, err := toolsOf(ctx, session)
	if err != nil {
		return nil, nil, err
	}
	var capabilities *mcp.ServerCapabilities
	if result := session.InitializeResult(); result != nil {
		capabilities = result.Capabilities
	}
	return tools, capabilities, nil
}

// connectToServe opens a session that will serve calls.
//
// It asks to hear about tool list changes, because a session that is going to be
// around is the one worth telling.
func (r *Relay) connectToServe(ctx context.Context) (*client.Session, error) {
	return r.connect(ctx, r.noteToolListChanged)
}

// connectToList opens a session only to read the tool list.
//
// It does not ask to hear about changes, and that is the point. The session is
// closed moments later, so there is nothing useful to tell it — and a server
// that announces its list whenever something connects would otherwise have this
// relay open a session to find out what changed, be told again by that session,
// open another, and never stop. For a spawned server, every turn of that is a
// new child process.
func (r *Relay) connectToList(ctx context.Context) (*client.Session, error) {
	return r.connect(ctx, nil)
}

// connect opens one MCP client session on the server being fronted.
//
// It uses mcp-lite rather than the SDK's client, so the tool list it declares
// to mesh carries each schema as the server wrote it.
//
// The session outlives ctx: cancelling it ends the handshake and nothing else.
// That is what lets a short deadline bound connecting without bounding the
// session it produces.
func (r *Relay) connect(ctx context.Context, onToolListChanged func()) (*client.Session, error) {
	if r.connectTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.connectTimeout)
		defer cancel()
	}

	transport, err := r.dial(ctx)
	if err != nil {
		return nil, fmt.Errorf("reaching the MCP server: %w", err)
	}

	// The session listens for changes only when the server says it reports
	// them, so a server that cannot report them costs nothing here.
	session, err := client.Connect(ctx, transport, &client.Options{
		ClientInfo:      r.clientInfo,
		ToolListChanged: onToolListChanged,
	})
	if err != nil {
		return nil, fmt.Errorf("connecting to the MCP server: %w", err)
	}
	return session, nil
}

// noteToolListChanged asks for one re-listing.
//
// A notification says the list moved but not what it moved to, and several
// arriving together need only one answer, so a full buffer is nothing to wait
// for. Dropping the notification rather than blocking also keeps the session's
// callback from waiting on the watcher.
func (r *Relay) noteToolListChanged() {
	select {
	case r.toolListChanges <- struct{}{}:
	default:
	}
}

// watchToolList re-lists the tools whenever a server says they moved, and tells
// mesh. It is the only place that re-lists, so two notifications cannot race
// each other into [protocol.Client.SetTools].
//
// It lists over a connection of its own rather than the one the notification
// arrived on. That connection belongs to a worker, which may have dropped it by
// the time this runs — and a notification is consumed when it is read, so a
// failed listing would lose the change for good and leave mesh queueing against
// a declaration that no longer matches.
func (r *Relay) watchToolList(ctx context.Context) {
	for {
		select {
		case <-r.toolListChanges:
			tools, capabilities, err := r.toolList(ctx)
			if err != nil {
				r.logger.Warn("re-listing the MCP server's tools failed", "error", err)
				continue
			}
			r.tunnel.SetCapabilities(capabilities)
			r.tunnel.SetTools(tools)
		case <-ctx.Done():
			return
		}
	}
}

func toolsOf(ctx context.Context, session *client.Session) ([]*mcp.Tool, error) {
	var tools []*mcp.Tool
	for tool, err := range session.Tools(ctx, nil) {
		if err != nil {
			return nil, fmt.Errorf("listing the MCP server's tools: %w", err)
		}
		tools = append(tools, tool)
	}
	return tools, nil
}

// finishedWithin waits for every worker to finish, reporting false if they are
// still going after grace.
func finishedWithin(dispatch dispatcher, grace time.Duration) bool {
	done := make(chan struct{})
	go func() {
		defer close(done)
		dispatch.wait()
	}()
	select {
	case <-done:
		return true
	case <-time.After(grace):
		return false
	}
}
