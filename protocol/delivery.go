package protocol

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Delivery is one request mesh has handed to this relay: a tool call, or a
// resource read for a relay that declared the resources capability.
//
// Whoever receives it owns it, and must finish it: [Delivery.Complete] or
// [Delivery.CompleteRead] with a result, [Delivery.Fail] with an error, or at
// least [Delivery.Close] to hand it back. Until one of those
// happens the client keeps renewing its lease, so mesh holds it for this relay
// and gives it to nobody else.
type Delivery struct {
	// ConversationID is the conversation whose run produced this call.
	//
	// It is informational. Mesh never reads it back, and a relay uses it only to
	// tell running instances apart, which it does only for a server that holds
	// state per conversation.
	ConversationID string

	// Call is the tool call to serve, and Read the resource read. Exactly one is
	// set. Their Session is nil: nothing here runs an mcp.Server, so there is no
	// session to attach.
	Call *mcp.CallToolRequest
	Read *mcp.ReadResourceRequest

	client  *Client
	receipt string
	id      jsonrpc.ID
	lease   time.Duration

	stopRenewal context.CancelFunc

	// done closes once, however the call ended, so Complete and Close can both
	// be reached from anywhere and neither acts twice.
	once sync.Once
}

// newDelivery reads a delivered request and starts renewing its lease.
func (c *Client) newDelivery(delivered *envelope) (*Delivery, error) {
	message, err := jsonrpc.DecodeMessage(delivered.Request)
	if err != nil {
		return nil, fmt.Errorf("the delivered message is not JSON-RPC: %w", err)
	}
	request, ok := message.(*jsonrpc.Request)
	if !ok {
		return nil, errors.New("the delivered message is not a JSON-RPC request")
	}
	call := &Delivery{
		ConversationID: delivered.ConversationID,
		client:         c,
		receipt:        delivered.Receipt,
		id:             request.ID,
		lease:          delivered.lease(),
	}
	switch request.Method {
	case methodCallTool:
		var params mcp.CallToolParamsRaw
		if err := json.Unmarshal(request.Params, &params); err != nil {
			return nil, fmt.Errorf("reading the call's parameters: %w", err)
		}
		call.Call = &mcp.CallToolRequest{Params: &params}
	case methodReadResource:
		var params mcp.ReadResourceParams
		if err := json.Unmarshal(request.Params, &params); err != nil {
			return nil, fmt.Errorf("reading the read's parameters: %w", err)
		}
		call.Read = &mcp.ReadResourceRequest{Params: &params}
	default:
		return nil, fmt.Errorf("this relay serves tools/call and resources/read, not %s", request.Method)
	}

	if !c.calls.add(call) {
		// The client began shutting down while this delivery was in flight.
		return nil, c.shutdownError()
	}

	renewalCtx, stop := context.WithCancel(context.WithoutCancel(c.supervisor.lifetime))
	call.stopRenewal = stop
	go call.keepLeased(renewalCtx)

	return call, nil
}

// Complete returns the result and ends the delivery.
//
// It keeps trying until it reaches mesh, because a result that is not delivered
// is work done for nothing. It returns when mesh has it, when ctx is done, or
// when mesh says the delivery is over — [ErrDeliveryOver], which means another
// relay took the call while this one was working on it, or the answer already
// landed. Either way there is nothing left to do.
//
// A result mesh will not accept is replaced with one saying so, rather than
// retried for ever or dropped: the run waiting on this call gets a tool error it
// can act on instead of hanging until the lease lapses.
func (t *Delivery) Complete(ctx context.Context, result *mcp.CallToolResult) error {
	if t.Call == nil {
		return errors.New("mcptunnel: this delivery is not a tool call")
	}
	body, err := t.responseBody(result)
	if err != nil {
		// Nothing was sent, so the delivery is still ours. The caller can try a
		// result that encodes, or Close the call and let mesh redeliver it.
		return err
	}
	return t.answer(ctx, body)
}

// CompleteRead returns the result of a resource read and ends the delivery. It
// retries the way [Delivery.Complete] does.
func (t *Delivery) CompleteRead(ctx context.Context, result *mcp.ReadResourceResult) error {
	if t.Read == nil {
		return errors.New("mcptunnel: this delivery is not a resource read")
	}
	body, err := t.responseBody(result)
	if err != nil {
		return err
	}
	return t.answer(ctx, body)
}

// Fail ends the delivery with the JSON-RPC error the MCP server gave, rather
// than with a result.
//
// A server that refuses a call — an unknown tool, parameters it will not accept
// — answers with a JSON-RPC error, and that is a perfectly good answer. Passing
// it on keeps the code and any data the server attached, so what reads the reply
// decides what to make of it. Flattening it into a tool error here would make
// that decision on everyone's behalf, and this is not the layer that knows.
//
// A tool that ran and failed is not this: that is a result with IsError set, and
// goes through [Delivery.Complete].
//
// Like Complete it keeps trying until mesh has it, and ends the delivery either
// way.
func (t *Delivery) Fail(ctx context.Context, failure *jsonrpc.Error) error {
	if failure == nil {
		return errors.New("mcptunnel: no error to report")
	}
	body, err := t.errorBody(failure)
	if err != nil {
		return err
	}
	return t.answer(ctx, body)
}

// answer submits one reply until mesh has it, and ends the delivery.
//
// A body mesh will not take is replaced once with a result saying so, which is
// the only thing left that can still reach the run waiting on the call.
func (t *Delivery) answer(ctx context.Context, body []byte) error {
	substituted := false
	for attempt := 0; ; attempt++ {
		err := t.submit(ctx, body)

		var rejected *bodyRejectedError
		switch {
		case err == nil:
			t.finish()
			return nil
		case errors.Is(err, ErrDeliveryOver), permanent(err):
			t.finish()
			return err
		case errors.As(err, &rejected):
			if substituted {
				// Even the substitute was refused. Stop: sending it again cannot
				// change the answer.
				t.finish()
				return err
			}
			body, err = t.rejectedBody(rejected)
			if err != nil {
				t.finish()
				return err
			}
			substituted = true
			continue
		case ctx.Err() != nil:
			return ctx.Err()
		}

		// Anything else is mesh being unreachable or unwell, and the result is
		// still worth delivering.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retryDelay(err, attempt)):
		}
	}
}

// errorBody encodes a JSON-RPC error as the body that answers this delivery.
//
// The id is the one mesh delivered, not anything the fronted server used: mesh
// pairs the reply with the request it sent.
func (t *Delivery) errorBody(failure *jsonrpc.Error) ([]byte, error) {
	raw, err := jsonrpc.EncodeMessage(&jsonrpc.Response{ID: t.id, Error: failure})
	if err != nil {
		return nil, fmt.Errorf("mcptunnel: encoding the reply: %w", err)
	}
	body, err := json.Marshal(&responseBody{Response: raw})
	if err != nil {
		return nil, fmt.Errorf("mcptunnel: encoding the response: %w", err)
	}
	return body, nil
}

// rejectedBody is what answers the delivery in place of a body mesh would not
// take: a tool error for a call, and a JSON-RPC error for a read, which has no
// error result of its own.
func (t *Delivery) rejectedBody(rejected *bodyRejectedError) ([]byte, error) {
	if t.Read != nil {
		return t.errorBody(rejectedRead(rejected))
	}
	return t.responseBody(rejectedResult(rejected))
}

// responseBody encodes a result as the body that answers this delivery.
func (t *Delivery) responseBody(result any) ([]byte, error) {
	encoded, err := json.Marshal(result)
	if err != nil {
		return nil, fmt.Errorf("mcptunnel: encoding the result: %w", err)
	}
	raw, err := jsonrpc.EncodeMessage(&jsonrpc.Response{ID: t.id, Result: encoded})
	if err != nil {
		return nil, fmt.Errorf("mcptunnel: encoding the reply: %w", err)
	}
	body, err := json.Marshal(&responseBody{Response: raw})
	if err != nil {
		return nil, fmt.Errorf("mcptunnel: encoding the response: %w", err)
	}
	return body, nil
}

// rejectedResult stands in for a result mesh would not take.
//
// It is a tool error rather than a JSON-RPC error because that is what the run
// waiting on the call can read: a model sees that the tool ran and its output
// could not be returned, which is the truth and is actionable, where a hung call
// is neither.
func rejectedResult(rejected *bodyRejectedError) *mcp.CallToolResult {
	reason := "this result could not be returned to the mesh"
	if rejected.tooLarge() {
		reason = "this result was too large to return to the mesh; ask the tool for less, or narrow what it returns"
	}
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{&mcp.TextContent{Text: reason}},
	}
}

// rejectedRead stands in for a read result mesh would not take.
func rejectedRead(rejected *bodyRejectedError) *jsonrpc.Error {
	reason := "this resource could not be returned to the mesh"
	if rejected.tooLarge() {
		reason = "this resource was too large to return to the mesh"
	}
	return &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: reason}
}

// Close hands the call back if it was not completed, and does nothing if it was.
//
// It is safe to call unconditionally, which is what makes `defer call.Close()`
// the right thing to write. Releasing is best-effort and happens in the
// background: it saves another relay waiting out the lease, and if it does not
// reach mesh the lease expiring has the same effect a little later.
func (t *Delivery) Close() {
	if !t.end() {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.client.supervisor.lifetime), 10*time.Second)
		defer cancel()
		_ = t.client.releaseReceipt(ctx, t.receipt)
	}()
}

// end finishes the call locally, reporting whether this was the caller that did
// it.
//
// It does no I/O. Everything that ends a call goes through here, and anything
// that wants to tell mesh does so afterwards: a request inside the once would
// block every other entrant behind it, so a Close during shutdown would stall
// the Complete of a result that had already landed.
func (t *Delivery) end() bool {
	ended := false
	t.once.Do(func() {
		ended = true
		t.stopRenewal()
		t.client.calls.remove(t)
	})
	return ended
}

// finish ends the call without handing it back, for a Complete that already
// answered it.
func (t *Delivery) finish() { t.end() }

// release hands the call back and waits for mesh to say so. Close does the same
// thing in the background; a shutdown wants to know it happened.
func (t *Delivery) release(ctx context.Context) error {
	if !t.end() {
		return nil
	}
	return t.client.releaseReceipt(ctx, t.receipt)
}

// submit posts the result once.
func (t *Delivery) submit(ctx context.Context, body []byte) error {
	return t.client.submitResponse(ctx, t.receipt, body)
}

// releaseReceipt hands one delivery back by its receipt alone.
//
// Ending a delivery needs nothing but its receipt, which is what lets this work
// for one that never became a Delivery: a delivery refused on arrival, or one
// that landed during a shutdown. Keeping it off Delivery is deliberate — those
// carry a renewal to stop and a place in the in-flight set to leave, and a
// half-built one would have neither.
func (c *Client) releaseReceipt(ctx context.Context, receipt string) error {
	if receipt == "" {
		return errors.New("mcptunnel: no receipt for this delivery")
	}

	resp, err := c.sendRequest(ctx, http.MethodDelete, pathLeases, schemeReceipt, receipt, nil)
	if err != nil {
		return fmt.Errorf("mcptunnel: handing a delivery back: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		return errorFromStatus("handing a delivery back", resp, credentialReceipt)
	}
	drainBody(resp)
	return nil
}

// submitResponse answers one delivery by its receipt alone.
func (c *Client) submitResponse(ctx context.Context, receipt string, body []byte) error {
	resp, err := c.sendRequest(ctx, http.MethodPost, pathResponses, schemeReceipt, receipt, body)
	if err != nil {
		return fmt.Errorf("mcptunnel: returning a result: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		return errorFromStatus("returning a result", resp, credentialReceipt)
	}
	drainBody(resp)
	return nil
}

// keepLeased renews while the caller is still working, so a slow tool does not
// have its call handed to another relay.
//
// It works from the lease mesh granted, not the one that was asked for: mesh may
// have given something else, and renewing against a longer interval than it is
// actually holding would give the work away mid-call.
func (t *Delivery) keepLeased(ctx context.Context) {
	// When mesh stops holding this delivery for us, as last known. Renewing moves
	// it; a failed renewal leaves it where it was.
	deadline := time.Now().Add(t.lease)

	for {
		// Half of what is left, rather than half the lease. A fixed interval gives
		// a failed renewal no second chance: the next attempt lands exactly as the
		// lease lapses. Halving what remains converges on the deadline instead, so
		// one lost round trip costs margin rather than the delivery.
		wait := time.Until(deadline) / 2
		if wait < shortestRenewal {
			// This lease is too near lapsing to be worth another round trip.
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}

		switch err := t.renew(ctx); {
		case err == nil:
			// Mesh sets the deadline to when it handled the request, which was a
			// little before now, so this errs on the safe side.
			deadline = time.Now().Add(t.lease)
		case ctx.Err() != nil, errors.Is(err, ErrDeliveryOver):
			// Mesh is holding this for somebody else now. There is nothing left
			// to renew, and Complete will say so.
			return
		}
	}
}

// shortestRenewal is the least time worth waiting before trying again. Below it
// the round trip would not finish before the lease lapsed anyway.
const shortestRenewal = 10 * time.Millisecond

func (t *Delivery) renew(ctx context.Context) error {
	path := fmt.Sprintf("%s?lease_ms=%d", pathLeases, t.lease.Milliseconds())
	resp, err := t.client.sendRequest(ctx, http.MethodPost, path, schemeReceipt, t.receipt, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		return errorFromStatus("renewing a lease", resp, credentialReceipt)
	}
	drainBody(resp)
	return nil
}

// handBack releases a delivery this relay is not going to serve, so another
// takes it straight away rather than waiting out its lease.
func (c *Client) handBack(delivered *envelope) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(c.supervisor.lifetime), 10*time.Second)
	defer cancel()

	_ = c.releaseReceipt(ctx, delivered.Receipt)
}

// refuseDelivery answers something that arrived but cannot be served as a tool
// call, so mesh is not left waiting out the lease for it.
func (c *Client) refuseDelivery(delivered *envelope, cause error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(c.supervisor.lifetime), 10*time.Second)
	defer cancel()

	id := requestIDOf(delivered.Request)
	raw, err := jsonrpc.EncodeMessage(&jsonrpc.Response{
		ID: id,
		// Method-not-found is what this is: mesh sent something this relay does
		// not serve.
		Error: &jsonrpc.Error{Code: jsonrpc.CodeMethodNotFound, Message: cause.Error()},
	})
	if err != nil {
		return
	}
	body, err := json.Marshal(&responseBody{Response: raw})
	if err != nil {
		return
	}

	// A refusal mesh will not take leaves the delivery held, so hand it back
	// instead. The lease lapsing would do the same thing eventually, and not
	// waiting for that is the point of releasing.
	if err := c.submitResponse(ctx, delivered.Receipt, body); err != nil {
		_ = c.releaseReceipt(ctx, delivered.Receipt)
	}
}

func requestIDOf(raw json.RawMessage) jsonrpc.ID {
	message, err := jsonrpc.DecodeMessage(raw)
	if err != nil {
		return jsonrpc.ID{}
	}
	if request, ok := message.(*jsonrpc.Request); ok {
		return request.ID
	}
	return jsonrpc.ID{}
}

// poll asks mesh for one call, reporting nil when the wait elapsed with nothing
// to do.
func (c *Client) poll(ctx context.Context, live *session) (*envelope, error) {
	path := fmt.Sprintf("%s?wait_ms=%d&lease_ms=%d",
		pathWork, defaultWait.Milliseconds(), defaultLease.Milliseconds())

	resp, err := c.sendRequest(ctx, http.MethodPost, path, schemeSession, live.token, nil)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("mcptunnel: asking for work: %w", err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusNoContent:
		drainBody(resp)
		return nil, nil
	case http.StatusOK:
	default:
		return nil, errorFromStatus("asking for work", resp, credentialSession)
	}

	var delivered envelope
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxBodyBytes)).Decode(&delivered); err != nil {
		return nil, fmt.Errorf("mcptunnel: reading a delivered call: %w", err)
	}
	if delivered.Receipt == "" {
		return nil, errors.New("mcptunnel: mesh delivered a call with no receipt")
	}
	return &delivered, nil
}
