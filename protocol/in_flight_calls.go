package protocol

import (
	"context"
	"sync"
)

// inFlightCalls is the tool calls handed to callers and not yet finished.
//
// It holds the calls themselves rather than a count because both things that
// read it need them: Shutdown waits for the set to empty, and Close hands back
// whatever is still in it so another relay takes that work straight away.
type inFlightCalls struct {
	mu    sync.Mutex
	calls map[*Delivery]struct{}

	// accepting goes false when the client starts shutting down. The flag lives
	// here rather than being read from the client's phase so that refusing and
	// listing what is outstanding happen under one lock: a caller checking the
	// phase and then adding leaves a window where a shutdown can decide the set
	// is empty and a call appear behind it.
	accepting bool

	// emptied is closed and replaced each time the set becomes empty, which is
	// what Shutdown waits on. A channel rather than a sync.WaitGroup so the wait
	// can respect a context, and so nothing has to be polled to notice.
	emptied chan struct{}
}

func newInFlightCalls() *inFlightCalls {
	return &inFlightCalls{
		calls:     make(map[*Delivery]struct{}),
		emptied:   make(chan struct{}),
		accepting: true,
	}
}

// add records a call handed to a caller, reporting false once the client has
// started shutting down and the caller must hand the delivery back instead.
func (f *inFlightCalls) add(call *Delivery) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	if !f.accepting {
		return false
	}
	f.calls[call] = struct{}{}
	return true
}

// stopAccepting refuses any further call and reports what is still outstanding,
// in one step so nothing can be added behind it.
func (f *inFlightCalls) stopAccepting() []*Delivery {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.accepting = false
	calls := make([]*Delivery, 0, len(f.calls))
	for call := range f.calls {
		calls = append(calls, call)
	}
	return calls
}

// remove records a call that has been completed or closed, and wakes anything
// waiting once the last one has gone.
func (f *inFlightCalls) remove(call *Delivery) {
	f.mu.Lock()
	defer f.mu.Unlock()

	delete(f.calls, call)
	if len(f.calls) == 0 {
		close(f.emptied)
		f.emptied = make(chan struct{})
	}
}

// awaitEmpty blocks until every call handed out has been completed or closed.
func (f *inFlightCalls) awaitEmpty(ctx context.Context) error {
	for {
		f.mu.Lock()
		remaining, emptied := len(f.calls), f.emptied
		f.mu.Unlock()

		if remaining == 0 {
			return nil
		}
		select {
		case <-emptied:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
