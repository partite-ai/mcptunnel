package mcptunnel

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// DefaultPool is how many instances of the served server are kept when nothing
// says otherwise.
const DefaultPool = 8

// DefaultIdleTimeout is how long a stateful instance with no traffic is kept.
//
// Nothing announces that a conversation has ended, so this is the only thing
// that reclaims an instance. A server that holds state wants it longer than the
// conversations that use it.
const DefaultIdleTimeout = 30 * time.Minute

// Server runs an mcp.Server over a mcptunnel.
//
// One mcp.Server serves every message. How many instances of it run, and what
// decides which instance serves a message, is the Stateful switch.
type Server struct {
	// Client is the tunnel to serve.
	Client *Client

	// MCP is the server to expose. Its tools are inventoried for every session.
	MCP *mcp.Server

	// Stateful says the served server holds state per conversation, so each
	// conversation gets an instance of its own rather than sharing a pool.
	//
	// It is off by default, because a 2026-07-28 server is stateless. Turning it
	// on works only with a single relay: relays on a subscription compete for
	// messages, so two of them serving one conversation is two instances with
	// diverging state.
	Stateful bool

	// Pool is how many instances to keep. Zero means DefaultPool. For a stateful
	// server it caps the conversations served at once rather than sizing a pool.
	Pool int

	// IdleTimeout overrides DefaultIdleTimeout for a stateful instance. Negative
	// disables reaping, which leaks an instance per conversation.
	IdleTimeout time.Duration

	Logger *slog.Logger

	// OnSession, if set, is called once a session is registered.
	OnSession func()

	mu sync.Mutex
	// free holds instances nothing is using. Stateless work takes one from here.
	free []*instance
	// held maps a conversation to its instance, for a stateful server.
	held map[string]*instance
	// live counts every instance, free or not, against Pool.
	live int
	// released fires when an instance goes back, so a waiter can retry.
	released chan struct{}
}

// instance is one running copy of the served server.
type instance struct {
	transport *InstanceTransport
	session   *mcp.ServerSession
	lastUsed  time.Time
}

// Run registers a session and serves until ctx is done.
func (s *Server) Run(ctx context.Context) error {
	s.mu.Lock()
	if s.held == nil {
		s.held = make(map[string]*instance)
	}
	if s.released == nil {
		s.released = make(chan struct{}, 1)
	}
	s.mu.Unlock()

	defer s.closeAll()

	// The relay asks for work only when it has somewhere to put it, so the pool
	// size is also how many messages it will hold at once.
	if s.Client.MaxInFlight == 0 {
		s.Client.MaxInFlight = s.pool()
	}

	if s.Stateful {
		if timeout := s.idleTimeout(); timeout > 0 {
			reaperCtx, stop := context.WithCancel(ctx)
			defer stop()
			go s.reapIdle(reaperCtx, timeout)
		}
	}

	return s.Client.Run(ctx, s)
}

func (s *Server) logger() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return s.Client.logger()
}

func (s *Server) pool() int {
	if s.Pool > 0 {
		return s.Pool
	}
	return DefaultPool
}

func (s *Server) idleTimeout() time.Duration {
	if s.IdleTimeout != 0 {
		return s.IdleTimeout
	}
	return DefaultIdleTimeout
}

// Declare implements Handler by inventorying the fronted server.
func (s *Server) Declare(ctx context.Context) (*Declaration, error) {
	return InventoryTools(ctx, s.MCP)
}

// HandleSession implements Handler.
func (s *Server) HandleSession(context.Context) {
	s.logger().Info("tunnel session registered")
	if s.OnSession != nil {
		s.OnSession()
	}
}

// HandleMessage implements Handler.
//
// The client holds one of these per free instance and does not ask for work
// beyond that, so an instance is normally waiting. Blocking here covers the
// case where one has not been handed back yet.
func (s *Server) HandleMessage(ctx context.Context, env *Envelope) {
	inst, err := s.acquire(ctx, env.ConversationID)
	if err != nil {
		s.logger().Error("could not get an instance to serve a tunnel message", "error", err)
		return
	}
	if !inst.transport.Deliver(env) {
		// Nothing should be queued behind it: an instance is handed one message
		// at a time. Mesh redelivers when the lease expires.
		s.logger().Warn("instance buffer full, dropping a message for redelivery")
		s.release(inst, env.ConversationID)
	}
}

// HandleSessionEnded implements Handler.
//
// Instances are kept across a new session: what a stateful server holds outlives
// one session, and a stateless pool costs nothing to keep warm.
func (s *Server) HandleSessionEnded(context.Context, error) {}

// acquire returns an instance to serve one message with, waiting for one when
// every instance is busy.
func (s *Server) acquire(ctx context.Context, conversationID string) (*instance, error) {
	for {
		inst, wait := s.tryAcquire(conversationID)
		if inst != nil {
			return inst, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-wait:
		}
	}
}

func (s *Server) tryAcquire(conversationID string) (*instance, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.held == nil {
		s.held = make(map[string]*instance)
	}
	if s.released == nil {
		s.released = make(chan struct{}, 1)
	}

	// A stateful server serves a conversation from the instance that already
	// holds its state, which is busy only if that conversation has a call in
	// flight.
	if s.Stateful {
		if inst, ok := s.held[conversationID]; ok {
			inst.lastUsed = time.Now()
			return inst, nil
		}
	}

	if len(s.free) > 0 {
		inst := s.free[len(s.free)-1]
		s.free = s.free[:len(s.free)-1]
		inst.lastUsed = time.Now()
		if s.Stateful {
			s.held[conversationID] = inst
		}
		return inst, nil
	}

	if s.live >= s.pool() {
		return nil, s.released
	}

	inst, err := s.start(conversationID)
	if err != nil {
		s.logger().Error("could not start an instance", "error", err)
		return nil, s.released
	}
	s.live++
	if s.Stateful {
		s.held[conversationID] = inst
	}
	return inst, nil
}

// start builds one instance. It runs with the lock held.
func (s *Server) start(name string) (*instance, error) {
	if !s.Stateful {
		name = "pooled"
	}
	transport := NewInstanceTransport(s.Client, name)

	inst := &instance{transport: transport, lastUsed: time.Now()}
	// The instance goes back to the pool when it has answered what it was given.
	transport.OnIdle = func() { s.release(inst, name) }

	// Connect returns once the instance is running; it reads from the transport's
	// inbox, which is why Deliver can be called immediately afterwards.
	session, err := s.MCP.Connect(context.Background(), transport, nil)
	if err != nil {
		return nil, err
	}
	inst.session = session
	return inst, nil
}

// release hands an instance back. A stateful one stays bound to its
// conversation and only the busy flag is cleared, which the pool expresses by
// leaving it out of free.
func (s *Server) release(inst *instance, conversationID string) {
	s.mu.Lock()
	inst.lastUsed = time.Now()
	if !s.Stateful {
		s.free = append(s.free, inst)
	}
	released := s.released
	s.mu.Unlock()

	select {
	case released <- struct{}{}:
	default:
	}
}

func (s *Server) reapIdle(ctx context.Context, timeout time.Duration) {
	t := time.NewTicker(timeout / 4)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			cutoff := time.Now().Add(-timeout)
			var stale []*mcp.ServerSession

			s.mu.Lock()
			for id, inst := range s.held {
				if inst.lastUsed.Before(cutoff) {
					delete(s.held, id)
					s.live--
					stale = append(stale, inst.session)
				}
			}
			s.mu.Unlock()

			for _, session := range stale {
				_ = session.Close()
			}
			if len(stale) > 0 {
				s.logger().Debug("reaped idle instances", "count", len(stale))
			}
		}
	}
}

func (s *Server) closeAll() {
	s.mu.Lock()
	instances := append([]*instance(nil), s.free...)
	for _, inst := range s.held {
		instances = append(instances, inst)
	}
	s.free = nil
	s.held = make(map[string]*instance)
	s.live = 0
	s.mu.Unlock()

	for _, inst := range instances {
		if inst.session != nil {
			_ = inst.session.Close()
		}
	}
}

var _ Handler = (*Server)(nil)
