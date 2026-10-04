package protocol

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

// supervisor keeps a session registered for as long as its client is running.
//
// It is the only thing that registers or replaces one. That is why a poll which
// finds mesh has forgotten its session need only retire it: the supervisor is
// watching for exactly that, so every reason a session ends is acted on in one
// place rather than wherever it was noticed.
//
// It owns a goroutine, and stop waits for that goroutine to finish — so a client
// that is closing can take the session knowing nothing will publish another
// behind it.
type supervisor struct {
	client *Client

	lifetime context.Context
	cancel   context.CancelFunc
	finished chan struct{}

	// toolsChanged carries the one thing a caller can tell a supervisor: that
	// the declaration is different now, so the session has to be replaced.
	toolsChanged chan struct{}
}

// startSupervisor runs a supervisor until [supervisor.stop].
func startSupervisor(client *Client) *supervisor {
	lifetime, cancel := context.WithCancel(context.Background())
	s := &supervisor{
		client:       client,
		lifetime:     lifetime,
		cancel:       cancel,
		finished:     make(chan struct{}),
		toolsChanged: make(chan struct{}, 1),
	}
	go s.run()
	return s
}

// stop ends the supervisor and waits for it to finish, so nothing registers a
// session after it returns.
func (s *supervisor) stop() {
	s.cancel()
	<-s.finished
}

// toolListChanged tells the supervisor the declaration is different now. It
// never blocks: a supervisor already told does not need telling twice.
func (s *supervisor) toolListChanged() {
	select {
	case s.toolsChanged <- struct{}{}:
	default:
	}
}

// run keeps a session registered for as long as the client is running.
//
// It is the only thing that registers or replaces one. Callers of TakeDelivery
// wait for whatever it has published rather than racing each other to create a
// session, which is what makes several concurrent callers share one.
func (s *supervisor) run() {
	defer close(s.finished)

	var attempt int
	for {
		list, revision, ok := s.awaitToolList()
		if !ok {
			return
		}

		// A live session is handed up so mesh registers the replacement before
		// it drops the old one. There is nothing to hand up the first time, or
		// after mesh has forgotten the last one.
		previous := ""
		if live := s.client.session.peek(); live != nil {
			previous = live.token
		}

		live, err := s.client.createSession(s.lifetime, list, previous)
		if err != nil {
			if s.lifetime.Err() != nil {
				return
			}
			// A body mesh refuses is as final as a credential it refuses: the
			// same declaration will be rejected every time. Retrying it for ever
			// leaves a relay that looks healthy and serves nothing, which is the
			// hardest kind of failure to find.
			var rejected *bodyRejectedError
			if permanent(err) || errors.As(err, &rejected) {
				s.client.session.terminate(err)
				return
			}
			attempt++
			if !s.waitBeforeRegistering(retryDelay(err, attempt)) {
				return
			}
			continue
		}
		attempt = 0
		s.client.session.publish(live)

		// Hold the session open until mesh ends it, the stream drops, or the
		// tool list changes. While nobody is polling, the heartbeats on this
		// stream are the only thing telling mesh the relay is still here.
		s.holdSession(live, revision)
	}
}

// retryDelay is how long to wait before trying again. Mesh pacing this relay
// says how long; anything else backs off.
func retryDelay(err error, attempt int) time.Duration {
	var paced *pacedError
	if errors.As(err, &paced) {
		return paced.after
	}
	return backoffDelay(attempt)
}

// waitBeforeRegistering waits out a failure, reporting false when the client is
// closing.
func (s *supervisor) waitBeforeRegistering(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-s.toolsChanged:
		return true
	case <-s.lifetime.Done():
		return false
	}
}

// holdSession keeps the event stream open until there is a reason to register
// another session.
//
// The stream is what keeps a session alive while nobody is polling, which is the
// ordinary state of a relay waiting for work. It also carries the one message
// mesh sends: that the session is over.
//
// Three things end a session, and all three come back here rather than being
// acted on wherever they were noticed. The stream ends, because mesh terminated
// the session or the connection dropped. A poll finds mesh has forgotten it and
// retires it. Or the caller declares a different tool list.
func (s *supervisor) holdSession(live *session, revision uint64) {
	ctx, cancel := context.WithCancel(s.lifetime)
	defer cancel()

	sessionOver := make(chan struct{})
	go func() {
		defer close(sessionOver)
		s.keepStreamOpen(ctx, live)
	}()

	retired := make(chan struct{})
	go func() {
		defer close(retired)
		s.client.session.awaitRetirement(ctx, live)
	}()

	for {
		select {
		case <-sessionOver:
			// Mesh ended the session. Retiring it is what tells anything parked
			// in TakeDelivery to wait for the replacement.
			s.client.session.retire(live)
			return
		case <-retired:
			// A poll found mesh had forgotten it.
			return
		case <-s.lifetime.Done():
			return
		case <-s.toolsChanged:
			if s.client.toolsRevision() != revision {
				return
			}
		}
	}
}

// keepStreamOpen holds the event stream for one session, reconnecting it for as
// long as the session lasts, and returns only once the session itself is over.
//
// A dropped stream is not a dead session. The protocol says to reconnect to the
// same session and that only a 401 means it has gone, so a connection that fails
// is retried here rather than being reported upwards as a reason to register
// again — registering a session per failed stream would hammer mesh with
// sessions and leave each one for it to expire.
func (s *supervisor) keepStreamOpen(ctx context.Context, live *session) {
	var attempt int
	for {
		switch outcome, err := s.readEvents(ctx, live); outcome {
		case sessionEnded:
			return
		case streamDropped:
			if ctx.Err() != nil {
				return
			}
			attempt++
			if !s.waitBeforeRegistering(retryDelay(err, attempt)) {
				return
			}
		default:
			// The stream ran and ended cleanly, which is mesh closing it rather
			// than ending the session. Reconnect without a delay once, then
			// back off like any other drop.
			if ctx.Err() != nil {
				return
			}
			attempt++
			if attempt > 1 && !s.waitBeforeRegistering(retryDelay(err, attempt)) {
				return
			}
		}
	}
}

// streamOutcome says why an event stream ended, which decides whether to
// reconnect it or give up on the session behind it.
type streamOutcome int

const (
	// streamDropped is a stream that failed or went quiet. The session may well
	// be fine, so the stream is reconnected.
	streamDropped streamOutcome = iota

	// streamClosed is a stream mesh ended cleanly without terminating the
	// session.
	streamClosed

	// sessionEnded is mesh saying the session itself is over: a terminated
	// event, or a 401 because it no longer has it.
	sessionEnded
)

// readEvents holds one event stream until it ends, and says why it did.
func (s *supervisor) readEvents(ctx context.Context, live *session) (streamOutcome, error) {
	// Cancelled if the headers do not arrive. It cannot be a plain deadline: the
	// body outlives the request by design, and a deadline would cut it.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	established := make(chan struct{})
	go func() {
		t := time.NewTimer(s.client.establishStreamTimeout)
		defer t.Stop()
		select {
		case <-established:
		case <-ctx.Done():
		case <-t.C:
			cancel()
		}
	}()

	resp, err := s.client.sendRequest(ctx, http.MethodGet, pathEvents, schemeSession, live.token, nil)
	close(established)
	if err != nil {
		return streamDropped, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		err := errorFromStatus("holding the event stream", resp, credentialSession)
		if errors.Is(err, errSessionGone) || permanent(err) {
			return sessionEnded, err
		}
		return streamDropped, err
	}

	// A heartbeat that does not arrive means the stream is dead at the network
	// level, whatever TCP still believes. Reading is what notices, so a watchdog
	// closes the body when two intervals pass with nothing on it.
	beat := make(chan struct{}, 1)
	watch, stopWatch := context.WithCancel(ctx)
	defer stopWatch()
	go func() {
		t := time.NewTimer(2 * live.heartbeat)
		defer t.Stop()
		for {
			select {
			case <-watch.Done():
				return
			case <-beat:
				t.Reset(2 * live.heartbeat)
			case <-t.C:
				resp.Body.Close()
				return
			}
		}
	}()

	var terminated bool
	readErr := readSSE(resp.Body, func(ev sseEvent) error {
		switch ev.name {
		case eventHeartbeat:
			select {
			case beat <- struct{}{}:
			default:
			}
		case eventTerminated:
			terminated = true
			return errors.New("the session was terminated")
		}
		return nil
	})
	switch {
	case terminated:
		return sessionEnded, nil
	case readErr != nil:
		return streamDropped, readErr
	}
	return streamClosed, nil
}

// awaitToolList blocks until SetTools has said what this relay serves, and
// returns that list with the revision it is. It reports false when the client is
// closing and nothing will be declared.
func (s *supervisor) awaitToolList() (declaration, uint64, bool) {
	for {
		s.client.tools.Lock()
		declared := declaration{tools: s.client.tools.list, capabilities: s.client.tools.capabilities}
		revision := s.client.tools.revision
		s.client.tools.Unlock()

		if declared.tools != nil {
			return declared, revision, true
		}
		select {
		case <-s.toolsChanged:
		case <-s.lifetime.Done():
			return declaration{}, 0, false
		}
	}
}

// declaration is what a session declares: the tools a relay serves, and the
// capabilities of its server.
type declaration struct {
	tools        json.RawMessage
	capabilities json.RawMessage
}
