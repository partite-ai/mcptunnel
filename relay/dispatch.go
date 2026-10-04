package relay

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/partite-ai/mcptunnel/protocol"
)

// errNoLongerAccepting reports a call dispatched after a relay stopped taking
// them. Only the taker dispatches and it stops first, so reaching this means
// something else started dispatching too.
var errNoLongerAccepting = errors.New("relay: no longer accepting calls")

// dispatcher hands a taken call to the connection that should serve it.
//
// There are two, because whether the MCP server holds state per conversation
// changes everything about which connection may serve a call, how many
// connections there are and what a failure costs. See [sharedWorkers] and
// [conversationWorkers].
type dispatcher interface {
	// dispatch gives one call to a worker, blocking until one takes it. Blocking
	// is what stops the relay taking more work than it can run.
	dispatch(ctx context.Context, call *protocol.Delivery) error

	// stopAccepting tells the workers that no more calls are coming. It is called
	// once the taker has returned, so no dispatch is in flight.
	stopAccepting()

	// wait returns once every worker has finished the call it held and closed its
	// connection.
	wait()
}

func (r *Relay) newDispatcher(ctx context.Context) dispatcher {
	if r.stateful {
		return newConversationWorkers(ctx, r)
	}
	return newSharedWorkers(ctx, r)
}

// JSON-RPC error codes the SDK uses for its own transport signalling rather than
// for anything a server said. They are ordinary JSON-RPC errors on the wire, so
// nothing but the code tells them apart from a server's refusal.
//
// See ErrClientClosing, ErrServerClosing and ErrRejected in the SDK's internal
// jsonrpc2 package, none of which its public API exports.
const (
	codeClientClosing       = -32003
	codeServerClosing       = -32004
	codeRejectedByTransport = -32005
)

// attemptsPerCall is how many connections one call may be tried on.
//
// Two, because the first may have died while it was idle and a fresh one serves
// the call as well. That holds for a stateful server too, even though the
// replacement has none of the conversation's state: the call will probably fail,
// but it fails with the server's own account of what is missing, which tells the
// caller more than this relay saying the connection broke.
const attemptsPerCall = 2

// serveCall runs one call on inst and ends the delivery.
//
// Every path ends the call: the server's result, the server's error, or a result
// this relay wrote explaining why there is neither. The one exception is a relay
// shutting down, where the call is handed back instead and mesh delivers it
// again, because an answer nobody waited for is worse than a redelivery.
func (r *Relay) serveCall(ctx context.Context, inst *instance, call *protocol.Delivery) {
	defer call.Close()

	if call.Read != nil {
		r.serveRead(ctx, inst, call)
		return
	}

	params := outgoingCall(call.Call.Params)

	var result *mcp.CallToolResult
	var err error
	for attempt := range attemptsPerCall {
		result, err = r.callOnce(ctx, inst, params)
		if err == nil || connectionSurvived(err) {
			break
		}

		// The connection is finished with, whatever happens next.
		inst.drop()
		if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || attempt == attemptsPerCall-1 {
			break
		}
		r.logger.Warn("the connection to the MCP server failed, trying a fresh one",
			"tool", params.Name, "conversation", call.ConversationID, "error", err)
	}

	switch {
	case err == nil:
		r.complete(ctx, call, result, params.Name)

	case ctx.Err() != nil:
		// Shutting down, so this call was cut short rather than answered. Handing
		// it back costs mesh a redelivery and costs the run waiting on it nothing.

	case errors.Is(err, context.DeadlineExceeded):
		// The relay's own deadline, not the caller's: ctx carries none. The server
		// is still working on something, so the connection went with it.
		r.logger.Warn("a tool call ran past the relay's deadline",
			"tool", params.Name, "conversation", call.ConversationID, "timeout", r.callTimeout)
		r.complete(ctx, call, timedOutResult(params.Name, r.callTimeout), params.Name)

	default:
		if refusal := serverRefusal(err); refusal != nil {
			// The server answered, and said no. Pass that on as it stands: the
			// code and whatever data it attached are for whatever reads the
			// reply to interpret, and this is not the layer that knows.
			if err := call.Fail(ctx, refusal); err != nil {
				r.logger.Warn("returning an error to mesh failed",
					"tool", params.Name, "conversation", call.ConversationID, "error", err)
			}
			return
		}
		r.logger.Warn("serving a tool call failed",
			"tool", params.Name, "conversation", call.ConversationID, "error", err)
		r.complete(ctx, call, unreachableResult(err), params.Name)
	}
}

// callOnce makes one attempt, bounded by the relay's call timeout so that a
// server which never answers cannot hold a worker for ever.
func (r *Relay) callOnce(ctx context.Context, inst *instance, params *mcp.CallToolParams) (*mcp.CallToolResult, error) {
	if r.callTimeout <= 0 {
		return inst.callTool(ctx, params)
	}
	callCtx, cancel := context.WithTimeout(ctx, r.callTimeout)
	defer cancel()
	return inst.callTool(callCtx, params)
}

func (r *Relay) complete(ctx context.Context, call *protocol.Delivery, result *mcp.CallToolResult, tool string) {
	if err := call.Complete(ctx, result); err != nil {
		r.logger.Warn("returning a result to mesh failed",
			"tool", tool, "conversation", call.ConversationID, "error", err)
	}
}

// serveRead reads one resource on inst and ends the delivery. It tries a fresh
// connection once, the way serveCall does. A read has no error result, so every
// failure is answered with a JSON-RPC error.
func (r *Relay) serveRead(ctx context.Context, inst *instance, call *protocol.Delivery) {
	params := &mcp.ReadResourceParams{Meta: maps.Clone(call.Read.Params.Meta), URI: call.Read.Params.URI}

	var result *mcp.ReadResourceResult
	var err error
	for attempt := range attemptsPerCall {
		result, err = r.readOnce(ctx, inst, params)
		if err == nil || connectionSurvived(err) {
			break
		}
		inst.drop()
		if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || attempt == attemptsPerCall-1 {
			break
		}
		r.logger.Warn("the connection to the MCP server failed, trying a fresh one",
			"uri", params.URI, "conversation", call.ConversationID, "error", err)
	}

	var failure *jsonrpc.Error
	switch {
	case err == nil:
		if err := call.CompleteRead(ctx, result); err != nil {
			r.logger.Warn("returning a resource to mesh failed",
				"uri", params.URI, "conversation", call.ConversationID, "error", err)
		}
		return
	case ctx.Err() != nil:
		// Shutting down: the read is handed back and mesh delivers it again.
		return
	case errors.Is(err, context.DeadlineExceeded):
		failure = &jsonrpc.Error{Code: jsonrpc.CodeInternalError,
			Message: fmt.Sprintf("reading %s did not finish within %s and was given up on", params.URI, r.callTimeout)}
	default:
		if failure = serverRefusal(err); failure == nil {
			failure = &jsonrpc.Error{Code: jsonrpc.CodeInternalError,
				Message: fmt.Sprintf("the MCP server behind this relay could not be reached: %s", err)}
		}
	}
	if err := call.Fail(ctx, failure); err != nil {
		r.logger.Warn("returning an error to mesh failed",
			"uri", params.URI, "conversation", call.ConversationID, "error", err)
	}
}

// readOnce makes one attempt at a read, bounded by the relay's call timeout.
func (r *Relay) readOnce(ctx context.Context, inst *instance, params *mcp.ReadResourceParams) (*mcp.ReadResourceResult, error) {
	if r.callTimeout <= 0 {
		return inst.readResource(ctx, params)
	}
	readCtx, cancel := context.WithTimeout(ctx, r.callTimeout)
	defer cancel()
	return inst.readResource(readCtx, params)
}

// outgoingCall turns a delivered call into one this relay can make.
//
// _meta travels. Mesh and the MCP server agree between themselves what is in
// there, and making the call again rather than forwarding its bytes means the
// relay has to carry it across on purpose. It is copied rather than shared,
// because the SDK writes its own entries into whatever map it is given and the
// delivered call is not this package's to alter.
func outgoingCall(delivered *mcp.CallToolParamsRaw) *mcp.CallToolParams {
	params := &mcp.CallToolParams{
		Meta:           maps.Clone(delivered.Meta),
		Name:           delivered.Name,
		InputResponses: delivered.InputResponses,
		RequestState:   delivered.RequestState,
	}
	if len(delivered.Arguments) > 0 {
		// Raw JSON re-encodes as itself, so the arguments reach the server as
		// they arrived. Leaving it unset for an empty value keeps a `null` out of
		// the request.
		params.Arguments = delivered.Arguments
	}
	return params
}

// connectionSurvived reports whether the connection can serve another call.
//
// Two things reach here without breaking it, and both mean this call is over
// rather than this connection: the server replying with a JSON-RPC error, and
// the transport refusing one call — a refused socket, a 503 — which the SDK
// marks with [codeRejectedByTransport] for exactly that reason. Neither is
// helped by trying again on a fresh connection a microsecond later.
//
// Anything else — a closed pipe, a dead child, an MCP session the server has
// forgotten — leaves nothing to call on, so the connection is replaced.
//
// The closing codes are named here rather than inferred, because they are
// JSON-RPC errors too and today only reach this package flattened into the text
// of [mcp.ErrConnectionClosed]. Reading them positively keeps this from
// inverting if the SDK ever wraps them with %w.
func connectionSurvived(err error) bool {
	var wire *jsonrpc.Error
	if !errors.As(err, &wire) {
		return false
	}
	return wire.Code != codeClientClosing && wire.Code != codeServerClosing
}

// serverRefusal returns the JSON-RPC error the MCP server answered with, or nil
// when the error came from somewhere short of the server.
func serverRefusal(err error) *jsonrpc.Error {
	var wire *jsonrpc.Error
	if !errors.As(err, &wire) {
		return nil
	}
	switch wire.Code {
	case codeClientClosing, codeServerClosing, codeRejectedByTransport:
		// The SDK's own signalling: the request never reached the server.
		return nil
	}
	return wire
}

// unreachableResult is what a run is told when the MCP server could not be
// reached at all.
//
// It is a result rather than a dropped delivery because the run waiting on this
// call deserves to be told, and because a relay whose server is down would
// otherwise take the same call again on every redelivery.
func unreachableResult(err error) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{&mcp.TextContent{
			Text: fmt.Sprintf("the MCP server behind this relay could not be reached: %s", err),
		}},
	}
}

// timedOutResult is what a run is told when the MCP server took longer than the
// relay allows.
func timedOutResult(tool string, limit time.Duration) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{&mcp.TextContent{
			Text: fmt.Sprintf("%s did not answer within %s and was given up on", tool, limit),
		}},
	}
}
