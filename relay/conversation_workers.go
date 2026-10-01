package relay

import (
	"context"
	"sync"
	"time"

	"github.com/partite-ai/mcptunnel/protocol"
)

// conversationWorkers serve an MCP server that holds state per conversation.
//
// A conversation gets a connection of its own, started by its first call and shut
// down once it has gone quiet for the idle timeout. The worker count does not
// apply: how many connections there are is how many conversations are live, which
// is mesh's business rather than the relay's.
//
// A conversation serves one call at a time. Dispatching a second call for a
// conversation that is still working blocks until the first is answered, which is
// the only ordering a server holding state can be assumed to tolerate.
//
// A connection that fails takes the conversation's state with it. The call is
// still tried on a replacement: it will probably fail, but the server's own
// account of what is missing beats this relay's account of a broken pipe.
type conversationWorkers struct {
	relay *Relay

	// callCtx bounds the calls, not the taking. It is cancelled only once the
	// shutdown grace has run out.
	callCtx context.Context

	mu             sync.Mutex
	byConversation map[string]*conversationWorker

	// stopping closes when no more calls are coming, which is the one fact a
	// worker and a dispatch both need. It is closed under mu, so no worker can
	// be started after a caller has begun waiting for them all to finish.
	stopping chan struct{}
	stopOnce sync.Once

	finished sync.WaitGroup
}

// conversationWorker is the one connection serving one conversation.
type conversationWorker struct {
	conversationID string

	// calls is unbuffered, so a second call for this conversation waits for the
	// first to be answered.
	calls chan *protocol.ToolCall

	// assignedCalls counts the calls given to this worker that it has not
	// finished. It is read and written under conversationWorkers.mu and it is
	// what stops a worker retiring between a dispatch choosing it and the call
	// reaching it.
	assignedCalls int
}

func newConversationWorkers(ctx context.Context, r *Relay) *conversationWorkers {
	return &conversationWorkers{
		relay:          r,
		callCtx:        ctx,
		byConversation: make(map[string]*conversationWorker),
		stopping:       make(chan struct{}),
	}
}

func (w *conversationWorkers) dispatch(ctx context.Context, call *protocol.ToolCall) error {
	worker, err := w.workerFor(call.ConversationID)
	if err != nil {
		return err
	}
	select {
	case worker.calls <- call:
		return nil
	case <-ctx.Done():
		w.callFinished(worker)
		return ctx.Err()
	}
}

func (w *conversationWorkers) stopAccepting() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.stopOnce.Do(func() { close(w.stopping) })
}

func (w *conversationWorkers) wait() { w.finished.Wait() }

// workerFor finds or starts the worker for a conversation, and counts the call
// against it so that it cannot retire before the call arrives.
func (w *conversationWorkers) workerFor(conversationID string) (*conversationWorker, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	select {
	case <-w.stopping:
		return nil, errNoLongerAccepting
	default:
	}

	worker := w.byConversation[conversationID]
	if worker == nil {
		worker = &conversationWorker{
			conversationID: conversationID,
			calls:          make(chan *protocol.ToolCall),
		}
		w.byConversation[conversationID] = worker

		w.finished.Add(1)
		go func() {
			defer w.finished.Done()
			w.relay.runConversationWorker(w, worker)
		}()
	}
	worker.assignedCalls++
	return worker, nil
}

// callFinished records that a call given to a worker is over, whether it was
// served or never reached it.
func (w *conversationWorkers) callFinished(worker *conversationWorker) {
	w.mu.Lock()
	defer w.mu.Unlock()
	worker.assignedCalls--
}

// retire takes a worker out of service, reporting false when a call is on its way
// to it and it has to stay.
func (w *conversationWorkers) retire(worker *conversationWorker) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if worker.assignedCalls > 0 {
		return false
	}
	if w.byConversation[worker.conversationID] == worker {
		delete(w.byConversation, worker.conversationID)
	}
	return true
}

// runConversationWorker serves one conversation's calls over a connection of its
// own, until the conversation goes quiet or the relay stops.
func (r *Relay) runConversationWorker(workers *conversationWorkers, worker *conversationWorker) {
	inst := r.newInstance()
	defer inst.drop()

	idle := time.NewTimer(r.idleTimeout)
	defer idle.Stop()

	for {
		select {
		case call := <-worker.calls:
			r.serveCall(workers.callCtx, inst, call)
			workers.callFinished(worker)
			idle.Reset(r.idleTimeout)

		case <-idle.C:
			// Nothing announces that a conversation has ended, so going quiet is
			// the only sign there is. A later call for the same conversation
			// starts a fresh connection, which has lost whatever this one held.
			if workers.retire(worker) {
				return
			}
			idle.Reset(r.idleTimeout)

		case <-workers.stopping:
			// Serve anything already handed over, then go.
			//
			// Nothing is normally waiting: only the taker dispatches, and it has
			// returned before stopping closes, so a worker reaching here has
			// already finished and counted off whatever it had. The loop is for
			// the case where that stops being true, and the receive is bounded by
			// the count rather than by hope — assignedCalls says exactly how many
			// senders are on their way.
			for !workers.retire(worker) {
				call := <-worker.calls
				r.serveCall(workers.callCtx, inst, call)
				workers.callFinished(worker)
			}
			return
		}
	}
}
