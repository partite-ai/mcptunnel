package mcptunnel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// fakeMesh is the smallest thing that speaks the mesh side of the tunnel: it
// registers a session, hands out queued messages to a poll, and collects what
// comes back.
type fakeMesh struct {
	t *testing.T

	mu            sync.Mutex
	declaration   *sessionRequest
	responses     map[string]json.RawMessage
	renewed       []string
	released      []string
	authorization string
	sessions      int
	previous      []string

	// terminate ends the next event stream, as mesh does when a key is revoked.
	terminate bool

	queue      chan *Envelope
	registered chan struct{}

	// pollWait is how long a poll with nothing to serve holds the request before
	// reporting that there is nothing to do.
	pollWait time.Duration
}

func newFakeMesh(t *testing.T) *fakeMesh {
	return &fakeMesh{
		t:          t,
		responses:  make(map[string]json.RawMessage),
		queue:      make(chan *Envelope, 8),
		registered: make(chan struct{}, 1),
		pollWait:   20 * time.Millisecond,
	}
}

func (m *fakeMesh) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+PathSessions, m.handleCreateSession)
	mux.HandleFunc("DELETE "+PathSessions, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET "+PathEvents, m.handleEvents)
	mux.HandleFunc("POST "+PathWork, m.handleWork)
	mux.HandleFunc("POST "+PathResponses, m.handleResponse)
	mux.HandleFunc("POST "+PathLeases, m.handleRenew)
	mux.HandleFunc("DELETE "+PathLeases, m.handleRelease)
	return mux
}

func (m *fakeMesh) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	var declaration sessionRequest
	if err := json.NewDecoder(r.Body).Decode(&declaration); err != nil {
		http.Error(w, "bad session request", http.StatusBadRequest)
		return
	}
	if declaration.Tools == nil {
		http.Error(w, "the session request has no tools", http.StatusBadRequest)
		return
	}

	m.mu.Lock()
	m.declaration = &declaration
	m.authorization = r.Header.Get("Authorization")
	m.sessions++
	m.previous = append(m.previous, declaration.PreviousSessionToken)
	token := fmt.Sprintf("pts_s%d_secret", m.sessions)
	m.mu.Unlock()

	select {
	case m.registered <- struct{}{}:
	default:
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(&sessionResponse{SessionToken: token, HeartbeatIntervalMS: 50})
}

// handleEvents holds the stream that keeps a session registered, and sends the
// heartbeats a relay measures a stalled connection against.
func (m *fakeMesh) handleEvents(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.Header.Get("Authorization"), SchemeSession+" ") {
		http.Error(w, "the session is gone", http.StatusUnauthorized)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	flusher := w.(http.Flusher)

	t := time.NewTicker(25 * time.Millisecond)
	defer t.Stop()
	for {
		m.mu.Lock()
		terminate := m.terminate
		m.terminate = false
		m.mu.Unlock()

		event := EventHeartbeat
		if terminate {
			event = EventTerminated
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: {}\n\n", event); err != nil {
			return
		}
		flusher.Flush()
		if terminate {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-t.C:
		}
	}
}

func (m *fakeMesh) handleWork(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.Header.Get("Authorization"), SchemeSession+" ") {
		http.Error(w, "the session is gone", http.StatusUnauthorized)
		return
	}

	select {
	case <-r.Context().Done():
		return
	case envelope := <-m.queue:
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(envelope)
	case <-time.After(m.pollWait):
		w.WriteHeader(http.StatusNoContent)
	}
}

// receiptOf reads the receipt a delivery is ended by. It is the whole
// authorization: a session that ended mid-call cannot strand the result.
func receiptOf(r *http.Request) string {
	value, _ := strings.CutPrefix(r.Header.Get("Authorization"), SchemeReceipt+" ")
	return value
}

func (m *fakeMesh) handleResponse(w http.ResponseWriter, r *http.Request) {
	receipt := receiptOf(r)
	if receipt == "" {
		http.Error(w, "this delivery is over", http.StatusConflict)
		return
	}

	body, _ := io.ReadAll(r.Body)
	var envelope ResponseEnvelope
	if err := json.Unmarshal(body, &envelope); err != nil {
		http.Error(w, "bad response", http.StatusBadRequest)
		return
	}

	m.mu.Lock()
	m.responses[receipt] = envelope.Response
	m.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (m *fakeMesh) handleRenew(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	m.renewed = append(m.renewed, receiptOf(r))
	m.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (m *fakeMesh) handleRelease(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	m.released = append(m.released, receiptOf(r))
	m.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (m *fakeMesh) responseFor(receipt string) (json.RawMessage, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	body, ok := m.responses[receipt]
	return body, ok
}

func (m *fakeMesh) sessionCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sessions
}

func (m *fakeMesh) previousTokens() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.previous...)
}

func (m *fakeMesh) declared() *sessionRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.declaration
}

// waitFor polls until cond holds, so a test does not depend on a fixed sleep.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// echoServer is a stock MCP server, built the way any application would build
// one.
func echoServer() *mcp.Server {
	server := mcp.NewServer(&mcp.Implementation{Name: "echo", Version: "1"}, nil)
	type echoArgs struct {
		Message string `json:"message" jsonschema:"the message to echo"`
	}
	mcp.AddTool(server, &mcp.Tool{
		Name:        "echo",
		Description: "Echo a message back",
	}, func(_ context.Context, _ *mcp.CallToolRequest, args echoArgs) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "you said: " + args.Message}},
		}, nil, nil
	})
	return server
}

// A relay registers a session, declares the tools it fronts, and serves a queued
// call it polled for.
func TestServerServesAQueuedToolCall(t *testing.T) {
	mesh := newFakeMesh(t)
	httpServer := httptest.NewServer(mesh.handler())
	defer httpServer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tunnelServer := &Server{
		Client: &Client{BaseURL: httpServer.URL, Token: "ptk_TEST_secret", Lease: time.Minute},
		MCP:    echoServer(),
	}
	go func() { _ = tunnelServer.Run(ctx) }()

	select {
	case <-mesh.registered:
	case <-ctx.Done():
		t.Fatal("the relay never registered a session")
	}

	// The declaration carries the tools, so mesh knows them without a round trip.
	declaration := mesh.declared()
	if declaration == nil {
		t.Fatal("no declaration was sent")
	}
	if declaration.Tools == nil || len(declaration.Tools.Tools) != 1 {
		t.Fatalf("expected one declared tool, got %+v", declaration.Tools)
	}
	if !strings.Contains(string(declaration.Tools.Tools[0]), `"echo"`) {
		t.Fatalf("expected the echo tool to be declared, got %s", declaration.Tools.Tools[0])
	}

	mesh.mu.Lock()
	authorization := mesh.authorization
	mesh.mu.Unlock()
	if authorization != SchemeBearer+" ptk_TEST_secret" {
		t.Fatalf("expected the tunnel key as a bearer token, got %q", authorization)
	}

	mesh.queue <- &Envelope{
		Receipt:        "receipt_1",
		ConversationID: "convo_1",
		LeaseMS:        60000,
		Headers:        map[string][]string{"Mcp-Method": {"tools/call"}, "Mcp-Name": {"echo"}},
		Request:        json.RawMessage(`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"echo","arguments":{"message":"hello"}}}`),
	}

	waitFor(t, "the response to receipt_1", func() bool {
		_, ok := mesh.responseFor("receipt_1")
		return ok
	})

	body, _ := mesh.responseFor("receipt_1")
	if !strings.Contains(string(body), "you said: hello") {
		t.Fatalf("expected the tool's result, got %s", body)
	}
	// The reply carries the JSON-RPC id it answers, which belongs to the message
	// rather than to the queue.
	if !strings.Contains(string(body), `"id":7`) {
		t.Fatalf("expected the reply to carry the request's JSON-RPC id, got %s", body)
	}
}

// A stateful server gets an instance per conversation, so two conversations do
// not share what one of them holds.
func TestServerGivesAStatefulServerAnInstancePerConversation(t *testing.T) {
	mesh := newFakeMesh(t)
	httpServer := httptest.NewServer(mesh.handler())
	defer httpServer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tunnelServer := &Server{
		Client:   &Client{BaseURL: httpServer.URL, Token: "ptk_TEST_secret", Lease: time.Minute},
		MCP:      echoServer(),
		Stateful: true,
	}
	go func() { _ = tunnelServer.Run(ctx) }()

	select {
	case <-mesh.registered:
	case <-ctx.Done():
		t.Fatal("the relay never registered a session")
	}

	for i, conversationID := range []string{"convo_a", "convo_b"} {
		mesh.queue <- &Envelope{
			Receipt:        fmt.Sprintf("receipt_%d", i),
			ConversationID: conversationID,
			LeaseMS:        60000,
			Request: json.RawMessage(fmt.Sprintf(
				`{"jsonrpc":"2.0","id":%d,"method":"tools/call","params":{"name":"echo","arguments":{"message":%q}}}`,
				i, conversationID)),
		}
	}

	for i, conversationID := range []string{"convo_a", "convo_b"} {
		receipt := fmt.Sprintf("receipt_%d", i)
		waitFor(t, "the response to "+receipt, func() bool {
			_, ok := mesh.responseFor(receipt)
			return ok
		})
		body, _ := mesh.responseFor(receipt)
		if !strings.Contains(string(body), "you said: "+conversationID) {
			t.Fatalf("%s got %s", receipt, body)
		}
	}

	// Two conversations means two MCP sessions on the one server.
	waitFor(t, "two sessions", func() bool {
		count := 0
		for range tunnelServer.MCP.Sessions() {
			count++
		}
		return count == 2
	})
}

// A relay asks for work only while it has somewhere to put it, which is the
// whole of the backpressure: with one instance busy, nothing further is claimed.
func TestClientDoesNotPollBeyondItsCapacity(t *testing.T) {
	mesh := newFakeMesh(t)
	httpServer := httptest.NewServer(mesh.handler())
	defer httpServer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	started := make(chan struct{}, 4)
	finish := make(chan struct{})
	client := &Client{
		BaseURL:     httpServer.URL,
		Token:       "ptk_TEST_secret",
		Lease:       time.Minute,
		MaxInFlight: 1,
	}
	handler := &blockingHandler{started: started, finish: finish}
	go func() { _ = client.Run(ctx, handler) }()

	select {
	case <-mesh.registered:
	case <-ctx.Done():
		t.Fatal("the relay never registered a session")
	}

	for i := range 3 {
		mesh.queue <- &Envelope{
			Receipt: fmt.Sprintf("receipt_%d", i),
			LeaseMS: 60000,
			Request: json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/call"}`),
		}
	}

	// One message is taken. The rest stay on the queue because the relay does not
	// ask for them.
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("the relay never took a message")
	}

	time.Sleep(200 * time.Millisecond)
	if len(started) != 0 {
		t.Fatalf("the relay took %d further messages while busy", len(started))
	}
	if remaining := len(mesh.queue); remaining != 2 {
		t.Fatalf("expected 2 messages still queued, got %d", remaining)
	}

	close(finish)
	waitFor(t, "the remaining messages", func() bool { return len(mesh.queue) == 0 })
}

// blockingHandler holds each message until it is told to let go, so a test can
// see what the relay does while it is busy.
type blockingHandler struct {
	started chan struct{}
	finish  chan struct{}
}

func (h *blockingHandler) Declare(context.Context) (*Declaration, error) {
	return &Declaration{Tools: &DeclaredTools{}}, nil
}
func (h *blockingHandler) HandleSession(context.Context)             {}
func (h *blockingHandler) HandleSessionEnded(context.Context, error) {}
func (h *blockingHandler) HandleMessage(ctx context.Context, _ *Envelope) {
	h.started <- struct{}{}
	select {
	case <-h.finish:
	case <-ctx.Done():
	}
}

// A refused tunnel key is not retried: it will not start working, and retrying
// hides the cause.
func TestClientDoesNotRetryAnUnauthorizedToken(t *testing.T) {
	var attempts int
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts++
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}))
	defer httpServer.Close()

	client := &Client{BaseURL: httpServer.URL, Token: "ptk_TEST_secret"}
	server := &Server{Client: client, MCP: echoServer()}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err := server.Run(ctx)
	if err == nil {
		t.Fatal("expected an error")
	}
	if attempts != 1 {
		t.Fatalf("expected one attempt, got %d", attempts)
	}
	if !strings.Contains(err.Error(), "unauthorized") {
		t.Fatalf("expected an unauthorized error, got %v", err)
	}
}

// A 403 means stop. Unlike a refused key it is about this relay rather than its
// credential, and creating another session is exactly what it must not do.
func TestClientStopsWhenToldTo(t *testing.T) {
	var attempts int
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts++
		http.Error(w, "stop", http.StatusForbidden)
	}))
	defer httpServer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client := &Client{BaseURL: httpServer.URL, Token: "ptk_TEST_secret"}
	err := (&Server{Client: client, MCP: echoServer()}).Run(ctx)
	if err == nil {
		t.Fatal("expected an error")
	}
	if attempts != 1 {
		t.Fatalf("expected one attempt, got %d", attempts)
	}
	if !strings.Contains(err.Error(), "stop") {
		t.Fatalf("expected a stop, got %v", err)
	}
}

// Defaulting to the cloud endpoint means a self-hosted deployment that forgets to
// set a URL fails against the wrong place, so the error has to say so.
func TestUnauthorizedMentionsTheDefaultedURL(t *testing.T) {
	client := &Client{Token: "ptk_TEST_secret"}
	if !client.UsingDefaultBaseURL() {
		t.Fatal("expected the default base URL to be in use")
	}

	resp := &http.Response{
		StatusCode: http.StatusUnauthorized,
		Body:       io.NopCloser(strings.NewReader("")),
	}
	err := client.statusError("creating a session", resp)
	if !strings.Contains(err.Error(), "No mesh URL was configured") {
		t.Fatalf("expected the error to explain the defaulted URL, got %v", err)
	}
}

// A 401 anywhere but creating a session is the session being gone, which is an
// ordinary thing to recover from rather than a credential problem.
func TestUnauthorizedOnAPollIsTheSessionEnding(t *testing.T) {
	client := &Client{BaseURL: "http://mesh.invalid", Token: "ptk_TEST_secret"}
	resp := &http.Response{
		StatusCode: http.StatusUnauthorized,
		Body:       io.NopCloser(strings.NewReader("")),
	}
	if err := client.statusError("polling for work", resp); err != errSessionGone {
		t.Fatalf("got %v, want the session to be reported gone", err)
	}
}

// A receipt authorizes one delivery and nothing else, so mesh can refuse a stale
// one and the relay learns that this delivery is over.
func TestClientReportsADeliveryIsOverOnAStaleReceipt(t *testing.T) {
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "this delivery is over", http.StatusConflict)
	}))
	defer httpServer.Close()

	client := &Client{BaseURL: httpServer.URL, Token: "ptk_TEST_secret"}
	err := client.SendResponse(context.Background(), "stale-receipt", &ResponseEnvelope{
		Response: json.RawMessage(`{"jsonrpc":"2.0","id":1,"result":{}}`),
	})
	if err != ErrDeliveryOver {
		t.Fatalf("got %v, want the delivery to be reported over", err)
	}
}

// A delivery with no receipt cannot be ended, and saying so beats posting
// without one and being told the delivery is over.
func TestClientRejectsAnEmptyReceipt(t *testing.T) {
	client := &Client{BaseURL: "http://127.0.0.1:1", Token: "ptk_TEST_secret"}

	if err := client.SendResponse(context.Background(), "", &ResponseEnvelope{
		Response: json.RawMessage(`{}`),
	}); err == nil {
		t.Fatal("expected an error")
	}
	if err := client.RenewLease(context.Background(), "", time.Minute); err == nil {
		t.Fatal("expected an error")
	}
	if err := client.ReleaseLease(context.Background(), ""); err == nil {
		t.Fatal("expected an error")
	}
}

// Mesh pacing a relay says how long to wait, which is what staggers a fleet that
// would otherwise all come back in the same second.
func TestClientHonoursRetryAfter(t *testing.T) {
	resp := &http.Response{
		StatusCode: http.StatusTooManyRequests,
		Header:     http.Header{"Retry-After": {"12"}},
		Body:       io.NopCloser(strings.NewReader("")),
	}
	err := (&Client{BaseURL: "http://mesh.invalid"}).statusError("creating a session", resp)

	var paced *pacedError
	if !errors.As(err, &paced) {
		t.Fatalf("got %v, want a paced error", err)
	}
	if paced.retryAfter != 12*time.Second {
		t.Fatalf("got %v, want 12s", paced.retryAfter)
	}
}

// A terminated session stops this relay taking work and starts another session,
// which is how a revoked key lands on a relay that is not polling.
func TestClientStartsANewSessionWhenTerminated(t *testing.T) {
	mesh := newFakeMesh(t)
	httpServer := httptest.NewServer(mesh.handler())
	defer httpServer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client := &Client{BaseURL: httpServer.URL, Token: "ptk_TEST_secret", Wait: 50 * time.Millisecond}
	go func() {
		_ = client.Run(ctx, &blockingHandler{started: make(chan struct{}, 4), finish: make(chan struct{})})
	}()

	waitFor(t, "the first session", func() bool { return mesh.sessionCount() == 1 })

	mesh.mu.Lock()
	mesh.terminate = true
	mesh.mu.Unlock()

	waitFor(t, "a replacement session", func() bool { return mesh.sessionCount() >= 2 })

	// There is no live session left to replace, so the new one hands nothing up.
	previous := mesh.previousTokens()
	if len(previous) < 2 || previous[1] != "" {
		t.Fatalf("a terminated session was handed up as though it were live: %q", previous[1])
	}
}

// A changed tool list replaces the session rather than waiting for the old one to
// lapse, and hands the live token up so mesh never believes nothing is there.
func TestClientReplacesItsSessionWhenToolsChange(t *testing.T) {
	mesh := newFakeMesh(t)
	httpServer := httptest.NewServer(mesh.handler())
	defer httpServer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	redeclare := make(chan func(), 1)
	client := &Client{
		BaseURL: httpServer.URL,
		Token:   "ptk_TEST_secret",
		Wait:    50 * time.Millisecond,
		Redeclare: func(fn func()) func() {
			select {
			case redeclare <- fn:
			default:
			}
			return func() {}
		},
	}
	go func() {
		_ = client.Run(ctx, &blockingHandler{started: make(chan struct{}, 4), finish: make(chan struct{})})
	}()

	waitFor(t, "the first session", func() bool { return mesh.sessionCount() == 1 })

	select {
	case fn := <-redeclare:
		fn()
	case <-ctx.Done():
		t.Fatal("the relay never offered a way to re-declare")
	}

	waitFor(t, "a replacement session", func() bool { return mesh.sessionCount() >= 2 })

	previous := mesh.previousTokens()
	if len(previous) < 2 || previous[1] != "pts_s1_secret" {
		t.Fatalf("the replacement did not hand up the live session: %q", previous)
	}
}
