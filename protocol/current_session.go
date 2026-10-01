package protocol

import (
	"context"
	"sync"
)

// currentSession is the session in use, as it changes.
//
// One thing is going on here and it is worth a type of its own: a value that is
// replaced as sessions come and go, that readers block on until there is one,
// and that can fail in a way no amount of waiting will fix. The supervisor
// publishes; everything else waits.
type currentSession struct {
	mu sync.Mutex

	// live is the session to use, nil while there is none.
	live *session

	// terminatedWith is why this stopped handing out sessions: a credential mesh
	// will never accept, or a shutdown. Once set there is nothing to wait for,
	// so every waiter is given it.
	terminatedWith error

	// updated is closed and replaced on every change, which is what a waiter
	// blocks on. A channel rather than a sync.Cond so waiting can respect a
	// context.
	updated chan struct{}
}

func newCurrentSession() *currentSession {
	return &currentSession{updated: make(chan struct{})}
}

// await returns the session to use, waiting until there is one.
//
// A caller whose poll found mesh had forgotten its session retires it and calls
// this again: retiring leaves none in use, so the wait lasts until the
// supervisor has published the replacement.
func (s *currentSession) await(ctx context.Context) (*session, error) {
	for {
		s.mu.Lock()
		live, ended, updated := s.live, s.terminatedWith, s.updated
		s.mu.Unlock()

		if ended != nil {
			return nil, ended
		}
		if live != nil {
			return live, nil
		}
		select {
		case <-updated:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// awaitRetirement blocks until live is no longer the session in use.
//
// This is how the supervisor learns that a poll found mesh had forgotten the
// session it registered, without the poller having to know that registering a
// replacement is the supervisor's job.
func (s *currentSession) awaitRetirement(ctx context.Context, live *session) {
	for {
		s.mu.Lock()
		current, updated := s.live, s.updated
		s.mu.Unlock()

		if current != live {
			return
		}
		select {
		case <-updated:
		case <-ctx.Done():
			return
		}
	}
}

// failure reports why this stopped handing out sessions, or nil while it may
// still hand out another.
func (s *currentSession) failure() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.terminatedWith
}

// peek reports the session in use without waiting, or nil when there is none.
func (s *currentSession) peek() *session {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.live
}

// publish records a newly registered session and wakes every waiter.
func (s *currentSession) publish(live *session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.live = live
	s.wakeLocked()
}

// retire drops a session mesh no longer has, reporting whether it was the one
// in use. A session that has already been replaced is left alone.
func (s *currentSession) retire(gone *session) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.live != gone {
		return false
	}
	s.live = nil
	s.wakeLocked()
	return true
}

// terminate stops this handing out sessions for good, and gives every waiter err
// from now on.
//
// It leaves the session in use alone, so a caller that still has to close that
// session can take it with detach.
func (s *currentSession) terminate(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.terminatedWith == nil {
		s.terminatedWith = err
	}
	s.wakeLocked()
}

// detach hands over the session in use and leaves none behind, for a shutdown
// that is about to close it.
func (s *currentSession) detach() *session {
	s.mu.Lock()
	defer s.mu.Unlock()
	live := s.live
	s.live = nil
	s.wakeLocked()
	return live
}

func (s *currentSession) wakeLocked() {
	close(s.updated)
	s.updated = make(chan struct{})
}
