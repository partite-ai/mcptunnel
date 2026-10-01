package relay

import (
	"context"
	"sync"
	"time"

	"github.com/partite-ai/mcptunnel/protocol"
)

// sharedWorkers serve an MCP server that holds no state between calls, where any
// connection may serve any call.
//
// There is no pool to borrow a connection from: a worker owns one connection for
// as long as it keeps using it, and there are as many workers as calls a relay
// will serve at once. Taking a call is handing it to a worker, so a relay cannot
// claim work it has nowhere to run.
type sharedWorkers struct {
	// calls is unbuffered, so a send waits for a worker to be free. That wait is
	// the whole of the relay's backpressure.
	calls chan *protocol.ToolCall

	// stopping closes when no more calls are coming, and is what workers leave
	// on. Closing calls instead would be shorter, and would turn a dispatch
	// arriving late into a panic rather than a refusal.
	stopping chan struct{}
	stopOnce sync.Once
	finished sync.WaitGroup
}

func newSharedWorkers(ctx context.Context, r *Relay) *sharedWorkers {
	w := &sharedWorkers{
		calls:    make(chan *protocol.ToolCall),
		stopping: make(chan struct{}),
	}
	for range r.workers {
		w.finished.Add(1)
		go func() {
			defer w.finished.Done()
			r.runSharedWorker(ctx, w)
		}()
	}
	return w
}

func (w *sharedWorkers) dispatch(ctx context.Context, call *protocol.ToolCall) error {
	select {
	case w.calls <- call:
		return nil
	case <-w.stopping:
		return errNoLongerAccepting
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *sharedWorkers) stopAccepting() {
	w.stopOnce.Do(func() { close(w.stopping) })
}

func (w *sharedWorkers) wait() { w.finished.Wait() }

// runSharedWorker serves calls one at a time over a connection of its own.
func (r *Relay) runSharedWorker(ctx context.Context, workers *sharedWorkers) {
	inst := r.newInstance()
	defer inst.drop()

	idle := time.NewTimer(r.idleTimeout)
	defer idle.Stop()

	for {
		select {
		case call := <-workers.calls:
			r.serveCall(ctx, inst, call)
			idle.Reset(r.idleTimeout)

		case <-idle.C:
			// Nothing to serve for a while, so let the server go. The next call
			// opens a fresh connection, and for a spawned server that means the
			// child exits instead of idling.
			inst.drop()

		case <-workers.stopping:
			return

		case <-ctx.Done():
			return
		}
	}
}
