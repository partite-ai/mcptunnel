package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// pool hands out instances of whatever a target uses to reach the application:
// a spawned child, or a slot bounding requests to an HTTP endpoint.
//
// An instance serves one message at a time, so the pool is also the target's
// concurrency limit. Acquiring blocks while every instance is busy, which is how
// a relay declines work it cannot start: the stream reader waits, mesh blocks on
// the write, and nothing further is claimed.
//
// Stateless is the default and the instance is interchangeable: any free one
// serves any message, and nothing is keyed, so nothing leaks between
// conversations because nothing is held. Stateful keys an instance to a
// conversation and reaps it on an idle timeout, which is the only thing that
// reclaims one: the protocol has no session lifecycle and nothing says a
// conversation has ended.
type pool[T any] struct {
	cfg TargetPool

	// open makes an instance, and shut disposes of one.
	open func() (T, error)
	shut func(T)

	mu       sync.Mutex
	free     []*slot[T]
	held     map[string]*slot[T]
	live     int
	closed   bool
	released chan struct{}
}

type slot[T any] struct {
	value    T
	lastUsed time.Time
}

func newPool[T any](cfg TargetPool, open func() (T, error), shut func(T)) *pool[T] {
	p := &pool[T]{
		cfg:      cfg,
		open:     open,
		shut:     shut,
		held:     make(map[string]*slot[T]),
		released: make(chan struct{}, 1),
	}
	if cfg.Stateful && cfg.IdleTimeout > 0 {
		go p.reapIdle()
	}
	return p
}

// acquire returns an instance to serve one message with, and the function that
// hands it back.
func (p *pool[T]) acquire(ctx context.Context, conversationID string) (T, func(), error) {
	for {
		s, err := p.tryAcquire(conversationID)
		if err != nil {
			var zero T
			return zero, nil, err
		}
		if s != nil {
			return s.value, func() { p.release(s) }, nil
		}

		p.mu.Lock()
		wait := p.released
		p.mu.Unlock()

		select {
		case <-ctx.Done():
			var zero T
			return zero, nil, ctx.Err()
		case <-wait:
		}
	}
}

// tryAcquire returns nil with no error when every instance is busy.
func (p *pool[T]) tryAcquire(conversationID string) (*slot[T], error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.closed {
		return nil, fmt.Errorf("the relay is shutting down")
	}

	// A stateful instance serves the conversation whose state it holds, and is
	// busy only while that conversation has a call in flight.
	if p.cfg.Stateful {
		if s, ok := p.held[conversationID]; ok {
			s.lastUsed = time.Now()
			return s, nil
		}
	}

	if n := len(p.free); n > 0 {
		s := p.free[n-1]
		p.free = p.free[:n-1]
		s.lastUsed = time.Now()
		if p.cfg.Stateful {
			p.held[conversationID] = s
		}
		return s, nil
	}

	if p.live >= p.size() {
		return nil, nil
	}

	value, err := p.open()
	if err != nil {
		return nil, err
	}
	s := &slot[T]{value: value, lastUsed: time.Now()}
	p.live++
	if p.cfg.Stateful {
		p.held[conversationID] = s
	}
	return s, nil
}

// release hands an instance back. A stateful one stays bound to its
// conversation, which the pool expresses by leaving it out of free.
func (p *pool[T]) release(s *slot[T]) {
	p.mu.Lock()
	s.lastUsed = time.Now()
	if !p.cfg.Stateful {
		p.free = append(p.free, s)
	}
	released := p.released
	p.mu.Unlock()

	select {
	case released <- struct{}{}:
	default:
	}
}

// count is how many instances exist, free or busy.
func (p *pool[T]) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.live
}

func (p *pool[T]) size() int {
	if p.cfg.Pool > 0 {
		return p.cfg.Pool
	}
	return defaultPool
}

func (p *pool[T]) reapIdle() {
	t := time.NewTicker(p.cfg.IdleTimeout / 4)
	defer t.Stop()
	for range t.C {
		cutoff := time.Now().Add(-p.cfg.IdleTimeout)

		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return
		}
		var stale []*slot[T]
		for id, s := range p.held {
			if s.lastUsed.Before(cutoff) {
				delete(p.held, id)
				p.live--
				stale = append(stale, s)
			}
		}
		p.mu.Unlock()

		for _, s := range stale {
			p.shut(s.value)
		}
	}
}

func (p *pool[T]) Close() {
	p.mu.Lock()
	p.closed = true
	stale := append([]*slot[T](nil), p.free...)
	for _, s := range p.held {
		stale = append(stale, s)
	}
	p.free = nil
	p.held = make(map[string]*slot[T])
	p.live = 0
	p.mu.Unlock()

	for _, s := range stale {
		p.shut(s.value)
	}
}
