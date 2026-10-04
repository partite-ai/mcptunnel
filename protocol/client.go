package protocol

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Client keeps a session registered with a mesh and hands out the tool calls it
// has queued.
//
// Work is pulled rather than pushed: mesh is asked for a call only while a
// caller is inside [Client.TakeDelivery]. Nothing is read ahead and nothing is
// buffered, so the caller's own concurrency is exactly how much work this relay
// holds, and a call that is slow to serve cannot stop others being taken.
//
// A session is kept registered in the background. Registering one, holding it
// open and replacing it when the tool list changes all happen without the
// caller doing anything; failures surface from TakeDelivery rather than from
// [Client.SetTools], which is why that takes no context and returns no error.
type Client struct {
	// Where to reach mesh, and what to present.
	baseURL    string
	token      string
	clientInfo *relayInfo
	httpClient *http.Client

	// session is the session in use, as it changes.
	session *currentSession

	// tools is what this relay serves. revision rises each time the caller
	// changes the list, which is what tells the supervisor to register a
	// session carrying the new one.
	tools struct {
		sync.Mutex
		list         json.RawMessage // a tools/list result, as it goes on the wire
		capabilities json.RawMessage // the server's capabilities, as they go on the wire
		revision     uint64
	}

	// calls are the tool calls handed to callers and not yet finished.
	calls *inFlightCalls

	// taking is held for the duration of one TakeDelivery, so a client makes at
	// most one request for work at a time however many callers it has.
	taking atomic.Bool

	// lifecycle is how far through its life this client is. The phases are
	// ordered and a client only moves forward, so one value rather than a pair
	// of flags that could contradict each other.
	lifecycle struct {
		sync.Mutex
		phase phase
	}

	// establishStreamTimeout bounds getting the response headers for an event
	// stream. The body is meant to stay open indefinitely, so the HTTP client
	// carries no timeout and the heartbeat watchdog cannot start until the stream
	// is running — which leaves opening it unbounded, and a hop that accepts the
	// connection and never answers would park the supervisor for good.
	//
	// Set once, before the supervisor starts, and only read after that.
	establishStreamTimeout time.Duration

	// supervisor registers sessions, holds them open and replaces them, on a
	// goroutine of its own.
	supervisor *supervisor
}

// defaultEstablishStreamTimeout is how long an event stream has to answer with
// its headers before the attempt is given up on.
const defaultEstablishStreamTimeout = 30 * time.Second

// An Option configures a Client. Options are given to [NewClient]; a client has
// no settings to change once it is running.
type Option func(*Client)

// WithClientInfo names this relay for an operator reading a list of them.
// Nothing routes on it.
func WithClientInfo(name, version string) Option {
	return func(c *Client) { c.clientInfo = &relayInfo{Name: name, Version: version} }
}

// WithHTTPClient replaces the HTTP client used to reach mesh.
//
// Give it no timeout. A poll and the event stream are both meant to be held
// open, and a deadline on the client would cut them at the same interval; each
// request carries its own context instead.
func WithHTTPClient(client *http.Client) Option {
	return func(c *Client) { c.httpClient = client }
}

// NewClient builds a client for one mesh and one tunnel key.
//
// An empty baseURL means the Partite cloud endpoint. Nothing is contacted until
// [Client.SetTools] says what this relay serves.
func NewClient(baseURL, token string, opts ...Option) *Client {
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	c := &Client{
		establishStreamTimeout: defaultEstablishStreamTimeout,

		baseURL:    strings.TrimSuffix(baseURL, "/"),
		token:      token,
		httpClient: &http.Client{},
		session:    newCurrentSession(),
		calls:      newInFlightCalls(),
	}
	for _, opt := range opts {
		opt(c)
	}

	c.supervisor = startSupervisor(c)
	return c
}

// SetTools declares what this relay serves.
//
// It registers a session carrying the new list in the background, handing up
// the live one so mesh never believes nothing is there. Declaring the same
// tools again does nothing. Errors are not reported here because there is
// nobody waiting on them; they surface from TakeDelivery, where someone is.
func (c *Client) SetTools(tools []*mcp.Tool) {
	if tools == nil {
		// Serving nothing is a valid declaration and a missing one is refused,
		// so send an empty array rather than letting nil marshal to null.
		tools = []*mcp.Tool{}
	}
	declaration, err := json.Marshal(struct {
		Tools []*mcp.Tool `json:"tools"`
	}{Tools: tools})
	if err != nil {
		c.session.terminate(fmt.Errorf("mcptunnel: encoding the tool list: %w", err))
		return
	}

	c.tools.Lock()
	unchanged := string(c.tools.list) == string(declaration)
	if !unchanged {
		c.tools.list = declaration
		c.tools.revision++
	}
	c.tools.Unlock()

	if !unchanged {
		c.supervisor.toolListChanged()
	}
}

// SetCapabilities declares the capabilities of the server this relay fronts.
// A relay that declares resources is given resource reads as well as tool
// calls. Like SetTools it registers a new session in the background when the
// declaration changes, and does nothing until SetTools has been called once.
func (c *Client) SetCapabilities(capabilities *mcp.ServerCapabilities) {
	var declaration json.RawMessage
	if capabilities != nil {
		encoded, err := json.Marshal(capabilities)
		if err != nil {
			c.session.terminate(fmt.Errorf("mcptunnel: encoding the server's capabilities: %w", err))
			return
		}
		declaration = encoded
	}

	c.tools.Lock()
	unchanged := string(c.tools.capabilities) == string(declaration)
	if !unchanged {
		c.tools.capabilities = declaration
		c.tools.revision++
	}
	listed := c.tools.list != nil
	c.tools.Unlock()

	if !unchanged && listed {
		c.supervisor.toolListChanged()
	}
}

// TakeDelivery waits for a tool call or a resource read and hands it over.
//
// It returns a call, or an error. Some of those errors are final — a refused
// key, a stop from mesh, a shutdown, a context that is done — and some are mesh
// being briefly unwell, which is reported rather than hidden so a relay that is
// getting nowhere says so. Mesh asking this relay to slow down is handled here
// and never reaches the caller.
//
// Whoever receives a call owns it and must finish it, with [Delivery.Complete]
// or at least [Delivery.Close].
//
// Only one call may be taken at a time: a second concurrent TakeDelivery reports
// [ErrTakeInProgress] rather than opening a second long poll. A relay serves
// several calls at once by taking one and handing it to a worker, which keeps a
// client to one poll and one event stream however much work it is doing.
func (c *Client) TakeDelivery(ctx context.Context) (*Delivery, error) {
	if !c.taking.CompareAndSwap(false, true) {
		return nil, ErrTakeInProgress
	}
	defer c.taking.Store(false)

	for {
		if err := c.shutdownError(); err != nil {
			return nil, err
		}

		live, err := c.session.await(ctx)
		if err != nil {
			return nil, err
		}

		delivered, err := c.poll(ctx, live)

		var paced *pacedError
		switch {
		case errors.As(err, &paced):
			// Mesh asked this relay to wait. Waiting is the whole point of it
			// saying so, and a caller looping on TakeDelivery would otherwise
			// re-poll at once.
			select {
			case <-time.After(paced.after):
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case errors.Is(err, errSessionGone):
			// Report it and wait. Registering the replacement belongs to the
			// supervisor, which is watching for exactly this.
			c.session.retire(live)
			continue
		case err != nil:
			if permanent(err) {
				c.session.terminate(err)
			}
			return nil, err
		case delivered == nil:
			// The wait elapsed with nothing to do, which is not an error.
			continue
		}

		call, err := c.newDelivery(delivered)
		if errors.Is(err, ErrShuttingDown) || errors.Is(err, ErrClosed) {
			// A poll already in flight when a shutdown began came back with
			// work. Hand it straight back rather than starting it.
			c.handBack(delivered)
			return nil, err
		}
		if err != nil {
			// Something arrived that cannot be served as a tool call. Answer it
			// so mesh is not left waiting out the lease, and ask again.
			c.refuseDelivery(delivered, err)
			continue
		}
		return call, nil
	}
}

// Failed reports why this client will never serve another call, or nil while it
// still might.
//
// Some failures are final: a credential mesh refuses, a declaration it rejects,
// a tool list that will not encode. Registering the same thing again cannot
// change the answer, so the supervisor stops rather than retrying for ever, and
// every later [Client.TakeDelivery] returns the same error. A caller looping on
// TakeDelivery asks this before treating a failure as worth another try —
// otherwise it waits and asks again at its own pace, for ever, which leaves a
// relay that looks healthy and serves nothing.
//
// A closed client has failed too, with [ErrClosed].
func (c *Client) Failed() error {
	return c.session.failure()
}

// Registered reports whether mesh currently holds a session for this relay.
//
// It is what a readiness probe wants: a relay that is up but has registered
// nothing serves no calls, and looks identical from outside to one that is
// working. It says nothing about whether there is work, and it can go false and
// true again as a session is replaced, so treat it as a sample rather than a
// promise about the next moment.
func (c *Client) Registered() bool {
	return c.session.peek() != nil
}

// AwaitRegistration blocks until mesh holds a session for this relay, and
// reports why it never will if that is the answer instead.
//
// A caller that only wants to know whether a relay is attached right now asks
// [Client.Registered]. This is for the caller that is waiting for it to happen:
// a startup check, or a probe that would rather block than be asked again.
func (c *Client) AwaitRegistration(ctx context.Context) error {
	_, err := c.session.await(ctx)
	return err
}

// Shutdown stops taking new work and waits for what is already out.
//
// Leases keep being renewed while it waits, so a call still being served is not
// handed to another relay halfway through. When everything has finished the
// session is closed, which is what stops mesh counting this relay as available.
//
// A ctx that expires with calls still running does not abandon the shutdown: the
// client is closed anyway, and the expiry is reported. What it does abandon is
// telling mesh — the leases and the session are left to lapse rather than being
// handed back, because that is what a caller who ran out of context asked for.
// Give Shutdown enough room for the work you expect if you would rather another
// relay picked that work up immediately.
func (c *Client) Shutdown(ctx context.Context) error {
	if !c.enterPhase(phaseDraining) {
		// Somebody else is already doing this. Say which, rather than claiming
		// to be closed when the shutdown is still under way.
		return c.shutdownError()
	}

	// Nothing further needs a session: a result goes back against its receipt,
	// not its session. So stop the supervisor rather than let it register one
	// nobody will poll, and turn away anything parked in TakeDelivery.
	c.supervisor.stop()
	c.session.terminate(ErrShuttingDown)

	// Refusing here rather than relying on the phase check is what closes the
	// window where a poll already in flight hands out a call behind the drain.
	c.calls.stopAccepting()

	// Close whatever the wait leaves behind, however the wait ends. Returning
	// early on an expired ctx would leave the session registered and every
	// outstanding lease held, with nothing but expiry to release them.
	return errors.Join(c.calls.awaitEmpty(ctx), c.Close(ctx))
}

// Close stops everything now.
//
// Anything still outstanding is handed back so another relay takes it straight
// away rather than waiting out its lease, and the session is closed. Both of
// those are courtesies to mesh, and ctx decides how many of them happen: a
// caller whose context is already done has asked to stop without telling mesh,
// and that is not a failure. Nothing is attempted and nothing is reported — the
// leases and the session lapse on their own, which costs time rather than
// correctness.
//
// The client is fully closed either way.
func (c *Client) Close(ctx context.Context) error {
	if !c.enterPhase(phaseClosed) {
		return nil
	}

	unfinished := c.calls.stopAccepting()

	// Stopping waits for the supervisor to finish, so nothing registers another
	// session after the one below is taken.
	c.supervisor.stop()

	c.session.terminate(ErrClosed)
	live := c.session.detach()

	// Only real failures are collected. A context that has run out is the caller
	// saying to stop here, so it stops, and says nothing about what it skipped.
	var errs []error
	for _, call := range unfinished {
		if ctx.Err() != nil {
			return errors.Join(errs...)
		}
		if err := call.release(ctx); err != nil && !errors.Is(err, ErrDeliveryOver) {
			errs = append(errs, err)
		}
	}
	if live != nil && ctx.Err() == nil {
		if err := c.deleteSession(ctx, live); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// phase is how far through its life a client is.
type phase int

const (
	// phaseRunning takes work and hands it out.
	phaseRunning phase = iota
	// phaseDraining takes no more, but finishes what is already out.
	phaseDraining
	// phaseClosed is done.
	phaseClosed
)

// enterPhase moves the client forward to next, reporting false when it is
// already there or past it. A client never moves back.
func (c *Client) enterPhase(next phase) bool {
	c.lifecycle.Lock()
	defer c.lifecycle.Unlock()
	if c.lifecycle.phase >= next {
		return false
	}
	c.lifecycle.phase = next
	return true
}

// shutdownError reports why no further call will be handed out, or nil when one
// still will be.
func (c *Client) shutdownError() error {
	c.lifecycle.Lock()
	defer c.lifecycle.Unlock()
	switch c.lifecycle.phase {
	case phaseClosed:
		return ErrClosed
	case phaseDraining:
		return ErrShuttingDown
	}
	return nil
}

// toolsRevision reports which revision of the tool list is current, so the
// supervisor can tell whether the caller has changed it.
func (c *Client) toolsRevision() uint64 {
	c.tools.Lock()
	defer c.tools.Unlock()
	return c.tools.revision
}

// backoff grows exponentially and then jitters, so a mesh restart does not
// bring every relay back in lockstep.
func backoffDelay(attempt int) time.Duration {
	const minDelay, maxDelay = time.Second, time.Minute
	d := minDelay << min(attempt, 16)
	if d > maxDelay || d <= 0 {
		d = maxDelay
	}
	return d/2 + time.Duration(rand.Int64N(int64(d/2)+1))
}
