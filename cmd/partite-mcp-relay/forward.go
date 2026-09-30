package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/partite-ai/mcptunnel"
)

// maxReplyBytes bounds what the application may answer with.
//
// The reply is held in memory, posted to mesh, and stored there against the
// request. An application that answers a tool call with a file rather than a
// result should fail here, where the log says which attachment it was, rather
// than as a rejected submission later.
const maxReplyBytes = 4 << 20

// forwardTarget posts each message to an MCP endpoint over HTTP.
//
// This is the integration case: the application serves MCP on a route on the
// connector it already runs, and the relay reaches it over loopback. Nothing new
// is bound and no inbound authentication is owed.
type forwardTarget struct {
	cfg    *ForwardConfig
	client *http.Client

	// slots bound how many requests are in flight. A 2026-07-28 application is
	// stateless and a slot holds nothing; a stateful one keeps the
	// Mcp-Session-Id the application minted for its conversation, and the pool's
	// idle timeout is what eventually gives it back.
	slots *pool[*forwardSlot]
}

// forwardSlot is one instance of the application as the relay sees it.
type forwardSlot struct {
	target *forwardTarget

	// mcpSessionID is what the application minted, for a stateful target. It
	// stays empty for a stateless one.
	mcpSessionID string
}

func newForwardTarget(cfg *ForwardConfig) *forwardTarget {
	t := &forwardTarget{cfg: cfg, client: &http.Client{Timeout: cfg.Timeout}}
	t.slots = newPool(cfg.TargetPool,
		func() (*forwardSlot, error) { return &forwardSlot{target: t}, nil },
		func(s *forwardSlot) { s.end() })
	return t
}

func (t *forwardTarget) Describe() string {
	if t.cfg.Stateful {
		return fmt.Sprintf("forward to %s (stateful, %d at once)", t.cfg.URL, t.cfg.Pool)
	}
	return fmt.Sprintf("forward to %s (pool of %d)", t.cfg.URL, t.cfg.Pool)
}

func (t *forwardTarget) Inventory(ctx context.Context) (*mcptunnel.Declaration, error) {
	transport := &mcp.StreamableClientTransport{
		Endpoint:   t.cfg.URL,
		HTTPClient: &http.Client{Transport: headerRoundTripper{headers: t.cfg.Headers}},
	}
	return inventoryVia(ctx, transport)
}

func (t *forwardTarget) Serve(ctx context.Context, env *mcptunnel.Envelope) (*mcptunnel.ResponseEnvelope, error) {
	slot, release, err := t.slots.acquire(ctx, env.ConversationID)
	if err != nil {
		return nil, err
	}
	defer release()
	return slot.serve(ctx, env)
}

func (s *forwardSlot) serve(ctx context.Context, env *mcptunnel.Envelope) (*mcptunnel.ResponseEnvelope, error) {
	t := s.target
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.cfg.URL, bytes.NewReader(env.Request))
	if err != nil {
		return nil, err
	}

	// Pass mesh's headers through untouched, then add the configured ones. The
	// configured headers are how the application recognises the relay, so they
	// must not be overridable by anything arriving from mesh.
	for name, values := range env.Headers {
		for _, v := range values {
			req.Header.Add(name, v)
		}
	}
	req.Header.Set("Content-Type", "application/json")
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "application/json, text/event-stream")
	}
	for name, value := range t.cfg.Headers {
		req.Header.Set(name, value)
	}
	if s.mcpSessionID != "" {
		req.Header.Set("Mcp-Session-Id", s.mcpSessionID)
	}

	resp, err := t.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("reaching the application: %w", err)
	}
	defer resp.Body.Close()

	if id := resp.Header.Get("Mcp-Session-Id"); id != "" && t.cfg.Stateful {
		// Only a stateful target keeps one. A stateless target sends no session
		// header, so an application that mints one anyway is told nothing about
		// it and treats each call as new, which is what stateless means.
		s.mcpSessionID = id
	}

	// 202 with no body is how a notification is acknowledged.
	if resp.StatusCode == http.StatusAccepted {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		detail, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return nil, fmt.Errorf("the application returned %d: %s", resp.StatusCode, strings.TrimSpace(string(detail)))
	}

	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	switch mediaType {
	case "text/event-stream":
		message, err := firstStreamedMessage(resp.Body)
		if err != nil {
			return nil, err
		}
		if message == nil {
			return nil, nil
		}
		if len(message) > maxReplyBytes {
			return nil, fmt.Errorf("the application's reply is larger than %d bytes", maxReplyBytes)
		}
		return &mcptunnel.ResponseEnvelope{Response: message}, nil
	default:
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxReplyBytes+1))
		if err != nil {
			return nil, fmt.Errorf("reading the application's reply: %w", err)
		}
		if len(body) > maxReplyBytes {
			return nil, fmt.Errorf("the application's reply is larger than %d bytes", maxReplyBytes)
		}
		if len(bytes.TrimSpace(body)) == 0 {
			return nil, nil
		}
		return &mcptunnel.ResponseEnvelope{Response: body}, nil
	}
}

// firstStreamedMessage pulls the response out of an SSE reply.
//
// An application may answer over a stream, and carrying every chunk back through
// the tunnel is deferred work. Until then the first JSON-RPC message is the
// reply, which is what an ordinary call returns.
func firstStreamedMessage(r io.Reader) (json.RawMessage, error) {
	var found json.RawMessage
	err := readEventStream(r, func(name string, data []byte) bool {
		if name != "" && name != "message" {
			return true
		}
		if len(bytes.TrimSpace(data)) == 0 {
			return true
		}
		found = append(json.RawMessage(nil), data...)
		return false
	})
	if err != nil {
		return nil, fmt.Errorf("reading the application's event stream: %w", err)
	}
	return found, nil
}

func (s *forwardSlot) end() {
	if s.mcpSessionID == "" {
		return
	}
	t := s.target

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, t.cfg.URL, nil)
	if err != nil {
		return
	}
	req.Header.Set("Mcp-Session-Id", s.mcpSessionID)
	for name, value := range t.cfg.Headers {
		req.Header.Set(name, value)
	}
	s.mcpSessionID = ""
	if resp, err := t.client.Do(req); err == nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<10))
		resp.Body.Close()
	}
}

func (t *forwardTarget) Close() { t.slots.Close() }

// OnToolsChanged does nothing for a forward target.
//
// A 2026-07-28 application is stateless and has no stream to push a notification
// on, so there is nothing to hear. Mesh re-reads the declaration when the relay
// next attaches.
func (t *forwardTarget) OnToolsChanged(func()) {}

// headerRoundTripper adds the configured headers to inventory requests. It
// clones the request rather than mutating it, which a RoundTripper must not do.
type headerRoundTripper struct {
	headers map[string]string
	next    http.RoundTripper
}

func (rt headerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	next := rt.next
	if next == nil {
		next = http.DefaultTransport
	}
	if len(rt.headers) == 0 {
		return next.RoundTrip(req)
	}
	clone := req.Clone(req.Context())
	for name, value := range rt.headers {
		clone.Header.Set(name, value)
	}
	return next.RoundTrip(clone)
}

var _ Target = (*forwardTarget)(nil)
