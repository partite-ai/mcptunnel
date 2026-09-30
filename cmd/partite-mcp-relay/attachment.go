package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/partite-ai/mcptunnel"
)

// runner serves one attachment: a credential, a target, and the session between
// them.
type runner struct {
	client *mcptunnel.Client
	target Target
	logger *slog.Logger

	// serving holds the receipts of deliveries taken but not yet answered, so
	// shutdown can hand them back rather than leaving them leased to a process
	// that is exiting.
	mu      sync.Mutex
	serving map[string]struct{}

	registered atomic.Bool
	draining   atomic.Bool
}

func newRunner(client *mcptunnel.Client, target Target, logger *slog.Logger) *runner {
	return &runner{
		client:  client,
		target:  target,
		logger:  logger,
		serving: make(map[string]struct{}),
	}
}

func (r *runner) Run(ctx context.Context) error {
	defer r.target.Close()
	return r.client.Run(ctx, r)
}

// Ready reports whether the attachment currently holds a session, for a health
// probe.
func (r *runner) Ready() bool { return r.registered.Load() }

func (r *runner) Declare(ctx context.Context) (*mcptunnel.Declaration, error) {
	decl, err := r.target.Inventory(ctx)
	if err != nil {
		return nil, err
	}
	r.logger.Info("inventoried the application", "tools", len(decl.Tools.Tools))
	return decl, nil
}

func (r *runner) HandleSession(context.Context) {
	r.registered.Store(true)
	r.logger.Info("serving", "target", r.target.Describe())
}

func (r *runner) HandleSessionEnded(context.Context, error) {
	r.registered.Store(false)
}

// HandleMessage serves one delivered message.
//
// It runs on a goroutine the client owns, and the client asks for work only
// while it has one free. Blocking here is therefore ordinary: it is the work
// being done, not a relay declining it.
func (r *runner) HandleMessage(ctx context.Context, env *mcptunnel.Envelope) {
	if r.draining.Load() {
		// Hand it straight back rather than starting work that will be abandoned.
		r.release(context.WithoutCancel(ctx), env.Receipt)
		return
	}

	r.track(env.Receipt)
	defer r.untrack(env.Receipt)

	stop := r.keepLeaseAlive(ctx, env.Receipt, env.Lease())
	defer stop()

	reply, err := r.target.Serve(ctx, env)
	if err != nil {
		r.logger.Error("the application failed to serve a request",
			"request_id", requestIDOf(env.Request),
			"conversation_id", env.ConversationID, "error", err)
		r.answer(ctx, env, errorReply(env.Request, err))
		return
	}
	if reply == nil {
		return
	}
	r.answer(ctx, env, reply)
}

// answer returns a reply, stopping quietly when mesh is no longer holding the
// delivery for this relay.
func (r *runner) answer(ctx context.Context, env *mcptunnel.Envelope, reply *mcptunnel.ResponseEnvelope) {
	err := r.client.SendResponse(ctx, env.Receipt, reply)
	switch {
	case err == nil:
	case errors.Is(err, mcptunnel.ErrDeliveryOver):
		// Another relay took this while we were working on it, or the answer
		// already landed. Either way it is answered and there is nothing to do.
		r.logger.Info("a delivery was already over when its answer arrived",
			"request_id", requestIDOf(env.Request))
	default:
		r.logger.Error("could not submit a response",
			"request_id", requestIDOf(env.Request), "error", err)
	}
}

// keepLeaseAlive renews while a request is being served, so a slow tool does not
// have its work handed to another relay. The application never has to know
// leases exist.
//
// The interval comes from the lease mesh granted rather than the one this relay
// asked for: mesh may have given something else, and renewing against a longer
// interval than it actually holds would hand the work away mid-call.
func (r *runner) keepLeaseAlive(ctx context.Context, receipt string, lease time.Duration) func() {
	interval := lease / 2
	if interval <= 0 {
		return func() {}
	}
	ctx, stop := context.WithCancel(ctx)
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				switch err := r.client.RenewLease(ctx, receipt, lease); {
				case err == nil, ctx.Err() != nil:
				case errors.Is(err, mcptunnel.ErrDeliveryOver):
					// Mesh is no longer holding this delivery for us, so there is
					// nothing left to renew.
					return
				default:
					// The receipt is a credential, so it is never logged.
					r.logger.Warn("could not renew a lease", "error", err)
				}
			}
		}
	}()
	return stop
}

func (r *runner) track(receipt string) {
	r.mu.Lock()
	r.serving[receipt] = struct{}{}
	r.mu.Unlock()
}

func (r *runner) untrack(receipt string) {
	r.mu.Lock()
	delete(r.serving, receipt)
	r.mu.Unlock()
}

func (r *runner) release(ctx context.Context, receipt string) {
	if receipt == "" {
		return
	}
	if err := r.client.ReleaseLease(ctx, receipt); err != nil && !errors.Is(err, mcptunnel.ErrDeliveryOver) {
		// The receipt is a credential, so it is never logged.
		r.logger.Warn("could not hand a delivery back", "error", err)
	}
}

// Drain hands back anything the relay was still serving when it stopped.
//
// Releasing matters: without it those deliveries stay leased until they expire,
// which delays another relay picking them up for no reason. An ephemeral CI run
// makes that visible quickly.
func (r *runner) Drain(ctx context.Context) {
	r.draining.Store(true)

	r.mu.Lock()
	outstanding := make([]string, 0, len(r.serving))
	for receipt := range r.serving {
		outstanding = append(outstanding, receipt)
	}
	r.mu.Unlock()

	if len(outstanding) == 0 {
		return
	}
	r.logger.Warn("handing back deliveries that did not finish", "count", len(outstanding))
	for _, receipt := range outstanding {
		r.release(ctx, receipt)
	}
}

// requestIDOf reads the JSON-RPC id off a delivered request, for correlating
// logs with mesh's. It is not a secret: it travels in the message itself.
func requestIDOf(request json.RawMessage) string {
	var probe struct {
		ID json.RawMessage `json:"id"`
	}
	if err := json.Unmarshal(request, &probe); err != nil {
		return ""
	}
	return string(probe.ID)
}

// errorReply builds a JSON-RPC error for a request the application could not
// serve, so mesh gets an answer instead of waiting for the lease to lapse.
func errorReply(request json.RawMessage, cause error) *mcptunnel.ResponseEnvelope {
	var probe struct {
		ID json.RawMessage `json:"id"`
	}
	_ = json.Unmarshal(request, &probe)
	if len(probe.ID) == 0 {
		probe.ID = json.RawMessage("null")
	}

	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      probe.ID,
		"error": map[string]any{
			// -32603 is JSON-RPC's internal error. The relay reached the server
			// and could not get an answer out of it.
			"code":    -32603,
			"message": failureDescription(cause),
		},
	})
	if err != nil {
		body = []byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"the relay could not serve this request"}}`)
	}
	return &mcptunnel.ResponseEnvelope{Response: body}
}

// failureDescription says what went wrong without quoting the application.
//
// The cause is written for the relay's own log and carries what is on this side
// of the tunnel: the target URL, and up to a few kilobytes of whatever the
// application put in its error body. This message goes the other way, into a
// JSON-RPC error that mesh stores against the request and a model reads as tool
// output. What the model needs is that the call did not happen and whether
// retrying is sensible, and the operator already has the detail where the same
// line names the attachment.
func failureDescription(cause error) string {
	switch {
	case errors.Is(cause, context.DeadlineExceeded):
		return "the relay timed out waiting for the application to answer"
	case errors.Is(cause, context.Canceled):
		return "the relay stopped waiting for the application to answer"
	default:
		return "the relay could not get an answer from the application; its log has the detail"
	}
}

var _ mcptunnel.Handler = (*runner)(nil)
