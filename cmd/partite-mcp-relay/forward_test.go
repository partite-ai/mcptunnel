package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/partite-ai/mcptunnel"
)

// Forwarding stays close to a byte relay, so what mesh sent arrives intact.
func TestForwardPassesTheMessageAndHeadersThrough(t *testing.T) {
	var gotBody []byte
	var gotMethod, gotName, gotSecret string

	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		gotMethod = r.Header.Get("Mcp-Method")
		gotName = r.Header.Get("Mcp-Name")
		gotSecret = r.Header.Get("X-Partite-Relay-Secret")

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[]}}`))
	}))
	defer app.Close()

	target := newForwardTarget(&ForwardConfig{
		URL:     app.URL,
		Headers: map[string]string{"X-Partite-Relay-Secret": "shared"},
	})
	defer target.Close()

	message := json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo"}}`)
	reply, err := target.Serve(context.Background(), &mcptunnel.Envelope{
		ConversationID: "session_1",
		Headers:        map[string][]string{"Mcp-Method": {"tools/call"}, "Mcp-Name": {"echo"}},
		Request:        message,
	})
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}

	if string(gotBody) != string(message) {
		t.Fatalf("the message was altered: got %s", gotBody)
	}
	if gotMethod != "tools/call" || gotName != "echo" {
		t.Fatalf("MCP headers were not forwarded: method %q name %q", gotMethod, gotName)
	}
	if gotSecret != "shared" {
		t.Fatalf("the configured header was not sent: %q", gotSecret)
	}
	if reply == nil || !strings.Contains(string(reply.Response), `"result"`) {
		t.Fatalf("expected the application's reply, got %+v", reply)
	}
}

// A configured header is how the application recognises the relay, so it must not
// be overridable by anything arriving from mesh.
func TestForwardConfiguredHeadersWinOverMesh(t *testing.T) {
	var got string
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("X-Partite-Relay-Secret")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{}}`))
	}))
	defer app.Close()

	target := newForwardTarget(&ForwardConfig{
		URL:     app.URL,
		Headers: map[string]string{"X-Partite-Relay-Secret": "the-real-one"},
	})
	defer target.Close()

	_, err := target.Serve(context.Background(), &mcptunnel.Envelope{
		Headers: map[string][]string{"X-Partite-Relay-Secret": {"spoofed"}},
		Request: json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`),
	})
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	if got != "the-real-one" {
		t.Fatalf("expected the configured header to win, got %q", got)
	}
}

// A legacy application mints an Mcp-Session-Id, which the relay holds and
// re-attaches for the same mesh session.
func TestForwardHoldsASessionIDOnlyWhenStateful(t *testing.T) {
	newApp := func(seen *[]string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			*seen = append(*seen, r.Header.Get("Mcp-Session-Id"))
			w.Header().Set("Mcp-Session-Id", "app-session-1")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{}}`))
		}))
	}

	call := func(t *testing.T, target *forwardTarget) {
		t.Helper()
		_, err := target.Serve(context.Background(), &mcptunnel.Envelope{
			ConversationID: "convo-1",
			Request:        json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`),
		})
		if err != nil {
			t.Fatalf("Serve: %v", err)
		}
	}

	// A stateful target keeps what the application minted for the conversation
	// and sends it back, which is the only reason to hold one at all.
	t.Run("stateful", func(t *testing.T) {
		var seen []string
		app := newApp(&seen)
		defer app.Close()

		cfg := &ForwardConfig{URL: app.URL}
		cfg.Stateful = true
		target := newForwardTarget(cfg)
		defer target.Close()

		call(t, target)
		call(t, target)

		if len(seen) != 2 || seen[0] != "" || seen[1] != "app-session-1" {
			t.Fatalf("expected the session id to be held and reused, saw %v", seen)
		}
	})

	// A stateless target never sends one, so an application that mints one anyway
	// is told nothing about it and treats each call as new.
	t.Run("stateless", func(t *testing.T) {
		var seen []string
		app := newApp(&seen)
		defer app.Close()

		target := newForwardTarget(&ForwardConfig{URL: app.URL})
		defer target.Close()

		call(t, target)
		call(t, target)

		if len(seen) != 2 || seen[0] != "" || seen[1] != "" {
			t.Fatalf("a stateless target should send no session id, saw %v", seen)
		}
	})
}

// An application may answer over a stream. Carrying every chunk through the tunnel
// is deferred, so the first JSON-RPC message is the reply.
func TestForwardReadsAStreamedReply(t *testing.T) {
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"streamed\":true}}\n\n"))
	}))
	defer app.Close()

	target := newForwardTarget(&ForwardConfig{URL: app.URL})
	defer target.Close()

	reply, err := target.Serve(context.Background(), &mcptunnel.Envelope{
		Request: json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`),
	})
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	if reply == nil || !strings.Contains(string(reply.Response), `"streamed":true`) {
		t.Fatalf("expected the streamed reply, got %+v", reply)
	}
}

// A notification is acknowledged with 202 and no body, and needs no reply.
func TestForwardReturnsNoReplyForANotification(t *testing.T) {
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	defer app.Close()

	target := newForwardTarget(&ForwardConfig{URL: app.URL})
	defer target.Close()

	reply, err := target.Serve(context.Background(), &mcptunnel.Envelope{
		Request: json.RawMessage(`{"jsonrpc":"2.0","method":"notifications/initialized"}`),
	})
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	if reply != nil {
		t.Fatalf("expected no reply, got %+v", reply)
	}
}

func TestForwardReportsAnApplicationError(t *testing.T) {
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "the route is not mounted", http.StatusNotFound)
	}))
	defer app.Close()

	target := newForwardTarget(&ForwardConfig{URL: app.URL})
	defer target.Close()

	_, err := target.Serve(context.Background(), &mcptunnel.Envelope{
		Request: json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`),
	})
	if err == nil {
		t.Fatal("expected an error")
	}
	if !strings.Contains(err.Error(), "404") || !strings.Contains(err.Error(), "not mounted") {
		t.Fatalf("expected the application's status and body in the error, got %v", err)
	}
}

// A request the application cannot serve still gets an answer, so mesh does not
// wait for the lease to lapse.
func TestErrorReplyCarriesTheRequestID(t *testing.T) {
	reply := errorReply(json.RawMessage(`{"jsonrpc":"2.0","id":42,"method":"tools/call"}`), io.EOF)

	var decoded struct {
		ID    int `json:"id"`
		Error struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(reply.Response, &decoded); err != nil {
		t.Fatalf("decoding the error reply: %v", err)
	}
	if decoded.ID != 42 {
		t.Fatalf("expected the request's id, got %d", decoded.ID)
	}
	if decoded.Error.Code != -32603 {
		t.Fatalf("expected a JSON-RPC internal error, got %d", decoded.Error.Code)
	}
	if strings.Contains(decoded.Error.Message, io.EOF.Error()) {
		t.Fatalf("the cause belongs in the relay's log, not in the reply: %q", decoded.Error.Message)
	}
	if decoded.Error.Message == "" {
		t.Fatal("expected a description of the failure")
	}
}

// What the application said stays on this side of the tunnel. The reply mesh
// stores, and a model reads, says only that the call did not happen.
func TestErrorReplyDoesNotQuoteTheApplication(t *testing.T) {
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "psycopg2.OperationalError: could not connect to db-primary.internal:5432", http.StatusInternalServerError)
	}))
	defer app.Close()

	target := newForwardTarget(&ForwardConfig{URL: app.URL})
	defer target.Close()

	_, err := target.Serve(context.Background(), &mcptunnel.Envelope{
		Request: json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/call"}`),
	})
	if err == nil {
		t.Fatal("expected an error")
	}

	reply := errorReply(json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/call"}`), err)
	for _, leaked := range []string{"db-primary.internal", "psycopg2", app.URL} {
		if strings.Contains(string(reply.Response), leaked) {
			t.Fatalf("the reply leaks %q: %s", leaked, reply.Response)
		}
	}
}

// A reply the application sends in place of a result is refused here rather than
// held in memory, posted to mesh and stored.
func TestForwardRefusesAnOversizedReply(t *testing.T) {
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(bytes.Repeat([]byte("a"), maxReplyBytes+1024))
	}))
	defer app.Close()

	target := newForwardTarget(&ForwardConfig{URL: app.URL})
	defer target.Close()

	_, err := target.Serve(context.Background(), &mcptunnel.Envelope{
		Request: json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/call"}`),
	})
	if err == nil {
		t.Fatal("expected the oversized reply to be refused")
	}
	if !strings.Contains(err.Error(), "larger than") {
		t.Fatalf("expected a size error, got %v", err)
	}
}
