package mcptunnel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/partite-ai/mcptunnel/protocol"
)

// --- a mesh to take work from ------------------------------------------------

// fakeMesh is the tunnel end of the protocol: it registers sessions, hands out
// queued calls and collects the answers.
type fakeMesh struct {
	server *httptest.Server
	mux    *http.ServeMux
	queue  chan *delivery

	nextReceipt atomic.Int64

	mu           sync.Mutex
	declared     [][]*mcp.Tool
	capabilities []json.RawMessage
	responses    map[string]json.RawMessage
	released     map[string]bool

	answered   chan string
	registered chan struct{}
	handedBack chan string
}

type delivery struct {
	Receipt        string          `json:"receipt"`
	ConversationID string          `json:"conversation_id"`
	LeaseMS        int64           `json:"lease_ms"`
	Request        json.RawMessage `json:"request"`
}

func startFakeMesh(t *testing.T) *fakeMesh {
	t.Helper()
	m := newFakeMesh()
	m.server = httptest.NewServer(m.mux)
	t.Cleanup(m.server.Close)
	return m
}

func newFakeMesh() *fakeMesh {
	m := &fakeMesh{
		queue:      make(chan *delivery, 64),
		responses:  make(map[string]json.RawMessage),
		released:   make(map[string]bool),
		answered:   make(chan string, 64),
		registered: make(chan struct{}, 64),
		handedBack: make(chan string, 64),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /mcp/tunnel/sessions", m.createSession)
	mux.HandleFunc("DELETE /mcp/tunnel/sessions", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /mcp/tunnel/events", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	})
	mux.HandleFunc("POST /mcp/tunnel/work", m.work)
	mux.HandleFunc("POST /mcp/tunnel/responses", m.respond)
	mux.HandleFunc("POST /mcp/tunnel/leases", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("DELETE /mcp/tunnel/leases", m.release)
	m.mux = mux
	return m
}

func (m *fakeMesh) createSession(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Tools struct {
			Tools []*mcp.Tool `json:"tools"`
		} `json:"tools"`
		Capabilities json.RawMessage `json:"capabilities"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)

	m.mu.Lock()
	m.declared = append(m.declared, body.Tools.Tools)
	m.capabilities = append(m.capabilities, body.Capabilities)
	m.mu.Unlock()

	select {
	case m.registered <- struct{}{}:
	default:
	}

	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"session_token":"pts_1_secret","heartbeat_interval_ms":60000}`))
}

func (m *fakeMesh) work(w http.ResponseWriter, r *http.Request) {
	select {
	case next := <-m.queue:
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(next)
	case <-time.After(50 * time.Millisecond):
		w.WriteHeader(http.StatusNoContent)
	case <-r.Context().Done():
	}
}

func (m *fakeMesh) respond(w http.ResponseWriter, r *http.Request) {
	receipt := strings.TrimPrefix(r.Header.Get("Authorization"), "Receipt ")

	var body struct {
		Response json.RawMessage `json:"response"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}

	m.mu.Lock()
	m.responses[receipt] = body.Response
	m.mu.Unlock()

	select {
	case m.answered <- receipt:
	default:
	}
	w.WriteHeader(http.StatusNoContent)
}

func (m *fakeMesh) release(w http.ResponseWriter, r *http.Request) {
	receipt := strings.TrimPrefix(r.Header.Get("Authorization"), "Receipt ")
	m.mu.Lock()
	m.released[receipt] = true
	m.mu.Unlock()
	select {
	case m.handedBack <- receipt:
	default:
	}
	w.WriteHeader(http.StatusNoContent)
}

func (m *fakeMesh) enqueue(tool string, args map[string]any) string {
	return m.enqueueWithMeta(tool, args, nil)
}

func (m *fakeMesh) enqueueWithMeta(tool string, args map[string]any, meta map[string]any) string {
	receipt := fmt.Sprintf("rcp_%d_%s", m.nextReceipt.Add(1), tool)

	params := map[string]any{"name": tool}
	if args != nil {
		params["arguments"] = args
	}
	if meta != nil {
		params["_meta"] = meta
	}
	request, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      receipt,
		"method":  "tools/call",
		"params":  params,
	})

	m.queue <- &delivery{Receipt: receipt, ConversationID: "convo-1", LeaseMS: 30_000, Request: request}
	return receipt
}

func (m *fakeMesh) awaitReply(t *testing.T, receipt string) (*mcp.CallToolResult, *jsonrpc.Error) {
	t.Helper()

	deadline := time.After(10 * time.Second)
	for {
		m.mu.Lock()
		raw, ok := m.responses[receipt]
		m.mu.Unlock()
		if ok {
			var reply struct {
				Result *mcp.CallToolResult `json:"result"`
				Error  *jsonrpc.Error      `json:"error"`
			}
			if err := json.Unmarshal(raw, &reply); err != nil {
				t.Fatalf("decoding the reply for %s: %v", receipt, err)
			}
			return reply.Result, reply.Error
		}
		select {
		case <-m.answered:
		case <-deadline:
			t.Fatalf("no answer for %s", receipt)
		}
	}
}

func (m *fakeMesh) awaitResult(t *testing.T, receipt string) *mcp.CallToolResult {
	t.Helper()
	result, rpcErr := m.awaitReply(t, receipt)
	if result == nil {
		t.Fatalf("the reply for %s was an error: %+v", receipt, rpcErr)
	}
	return result
}

func (m *fakeMesh) awaitDeclarations(t *testing.T, n int) [][]*mcp.Tool {
	t.Helper()

	deadline := time.After(10 * time.Second)
	for {
		m.mu.Lock()
		got := len(m.declared)
		m.mu.Unlock()
		if got >= n {
			m.mu.Lock()
			defer m.mu.Unlock()
			return append([][]*mcp.Tool(nil), m.declared...)
		}
		select {
		case <-m.registered:
		case <-deadline:
			t.Fatalf("expected %d declarations, got %d", n, got)
		}
	}
}

// --- running a server over the tunnel ----------------------------------------

func objectSchema() *jsonschema.Schema { return &jsonschema.Schema{Type: "object"} }

func textOf(t *testing.T, result *mcp.CallToolResult) string {
	t.Helper()
	if len(result.Content) == 0 {
		t.Fatalf("the result carried no content: %+v", result)
	}
	text, ok := result.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("expected text content, got %T", result.Content[0])
	}
	return text.Text
}

type running struct {
	t      *testing.T
	client *protocol.Client
	stop   context.CancelFunc
	ran    chan error

	once     sync.Once
	returned error
}

func serve(t *testing.T, mesh *fakeMesh, server *mcp.Server, opts ...Option) *running {
	t.Helper()

	client := protocol.NewClient(mesh.server.URL, "prt_tk_1_secret")
	ctx, cancel := context.WithCancel(context.Background())

	r := &running{t: t, client: client, stop: cancel, ran: make(chan error, 1)}
	go func() { r.ran <- server.Run(ctx, NewTransport(client, opts...)) }()

	t.Cleanup(func() { r.shutdown() })
	return r
}

func (r *running) shutdown() error {
	r.t.Helper()
	r.once.Do(func() {
		r.stop()
		select {
		case r.returned = <-r.ran:
		case <-time.After(20 * time.Second):
			r.t.Error("Run did not return")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = r.client.Close(ctx)
	})
	return r.returned
}

func echoServer() *mcp.Server {
	server := mcp.NewServer(&mcp.Implementation{Name: "echo", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "echo", InputSchema: objectSchema()},
		func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			var args struct {
				Text string `json:"text"`
			}
			_ = json.Unmarshal(req.Params.Arguments, &args)
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: args.Text}}}, nil
		})
	return server
}

// --- tests -------------------------------------------------------------------

func TestTheServersToolsAreDeclared(t *testing.T) {
	mesh := startFakeMesh(t)
	serve(t, mesh, echoServer())

	declared := mesh.awaitDeclarations(t, 1)
	if len(declared[0]) != 1 || declared[0][0].Name != "echo" {
		t.Fatalf("the tool list did not reach mesh: %+v", declared[0])
	}
}

func TestACallIsServedAndAnswered(t *testing.T) {
	mesh := startFakeMesh(t)
	serve(t, mesh, echoServer())
	mesh.awaitDeclarations(t, 1)

	receipt := mesh.enqueue("echo", map[string]any{"text": "hello"})
	if got := textOf(t, mesh.awaitResult(t, receipt)); got != "hello" {
		t.Fatalf("the call was answered %q", got)
	}
}

// The engine and the MCP server agree between themselves what travels in _meta,
// so it has to survive a transport that adds its own entries to it.
func TestMetaFromMeshReachesTheServer(t *testing.T) {
	mesh := startFakeMesh(t)

	var seen mcp.Meta
	server := mcp.NewServer(&mcp.Implementation{Name: "meta", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "look", InputSchema: objectSchema()},
		func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			seen = req.Params.Meta
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil
		})

	serve(t, mesh, server)
	mesh.awaitDeclarations(t, 1)

	receipt := mesh.enqueueWithMeta("look", nil, map[string]any{"partite.ai/impersonation_token": "tok-1"})
	mesh.awaitResult(t, receipt)

	if seen["partite.ai/impersonation_token"] != "tok-1" {
		t.Fatalf("_meta did not travel: %+v", seen)
	}
}

// A server that refuses a call answers with a JSON-RPC error, and mesh gets that
// rather than a result this transport wrote on the server's behalf.
func TestAServerRefusalTravelsAsAnError(t *testing.T) {
	mesh := startFakeMesh(t)
	serve(t, mesh, echoServer())
	mesh.awaitDeclarations(t, 1)

	receipt := mesh.enqueue("absent", nil)
	result, rpcErr := mesh.awaitReply(t, receipt)
	if result != nil {
		t.Fatalf("the refusal was flattened into a result: %+v", result)
	}
	if rpcErr == nil || !strings.Contains(rpcErr.Message, "absent") {
		t.Fatalf("the server's error did not travel: %+v", rpcErr)
	}
}

// Work is claimed only when there is somewhere to run it, which is what stops a
// relay sitting on leases it cannot serve.
func TestNoMoreCallsRunAtOnceThanAllowed(t *testing.T) {
	mesh := startFakeMesh(t)

	var running, highest atomic.Int64
	server := mcp.NewServer(&mcp.Implementation{Name: "counting", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "count", InputSchema: objectSchema()},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			now := running.Add(1)
			for {
				was := highest.Load()
				if now <= was || highest.CompareAndSwap(was, now) {
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
			running.Add(-1)
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil
		})

	serve(t, mesh, server, WithMaxConcurrent(2))
	mesh.awaitDeclarations(t, 1)

	receipts := make([]string, 8)
	for i := range receipts {
		receipts[i] = mesh.enqueue("count", nil)
	}
	for _, receipt := range receipts {
		mesh.awaitResult(t, receipt)
	}

	if got := highest.Load(); got > 2 {
		t.Fatalf("%d calls ran at once with a limit of two", got)
	}
}

// A notification says the list moved but not what it moved to, so the transport
// asks again and declares what it finds.
func TestAChangedToolListIsDeclaredAgain(t *testing.T) {
	mesh := startFakeMesh(t)

	server := echoServer()
	serve(t, mesh, server)
	mesh.awaitDeclarations(t, 1)

	server.AddTool(&mcp.Tool{Name: "shout", InputSchema: objectSchema()},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{}, nil
		})

	declared := mesh.awaitDeclarations(t, 2)
	latest := declared[len(declared)-1]
	if len(latest) != 2 {
		t.Fatalf("the new tool was not declared: %+v", latest)
	}
}

// A server has no way to call its client from 2026-07-28, and the SDK refuses
// the old calls before they reach a transport. This is the guard underneath
// that, so it is exercised where a server could still reach it.
func TestACallFromTheServerIsRefused(t *testing.T) {
	mesh := startFakeMesh(t)

	client := protocol.NewClient(mesh.server.URL, "prt_tk_1_secret")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Close(ctx)
	})

	opened, err := NewTransport(client).Connect(context.Background())
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer opened.Close()
	conn := opened.(*connection)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// What the transport asks for on its own behalf, out of the way first: the
	// subscription and the capabilities. The tool list waits for an answer to
	// the second.
	for range 2 {
		if _, err := conn.Read(ctx); err != nil {
			t.Fatalf("reading the transport's own requests: %v", err)
		}
	}

	id, _ := jsonrpc.MakeID(float64(99))
	if err := conn.Write(ctx, &jsonrpc.Request{ID: id, Method: "sampling/createMessage"}); err != nil {
		t.Fatalf("Write: %v", err)
	}

	msg, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	resp, ok := msg.(*jsonrpc.Response)
	if !ok {
		t.Fatalf("expected a response, got %T", msg)
	}
	if resp.ID != id {
		t.Fatalf("the refusal answered the wrong request: %v", resp.ID)
	}

	var refusal *jsonrpc.Error
	if !errors.As(resp.Error, &refusal) {
		t.Fatalf("expected a JSON-RPC error, got %v", resp.Error)
	}
	if refusal.Code != jsonrpc.CodeMethodNotFound || !strings.Contains(refusal.Message, "tunnel") {
		t.Fatalf("the refusal did not say why: %+v", refusal)
	}
}

// Closing abandons the handlers in flight, so the work they were doing is handed
// back and mesh offers it to another relay rather than waiting out the lease.
func TestACallStillRunningAtCloseIsHandedBack(t *testing.T) {
	mesh := startFakeMesh(t)

	started := make(chan struct{})
	server := mcp.NewServer(&mcp.Implementation{Name: "slow", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "wait", InputSchema: objectSchema()},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			close(started)
			// Long enough to still be running at close, and short enough that the
			// goroutine does not outlive the test.
			time.Sleep(500 * time.Millisecond)
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "finished"}}}, nil
		})

	r := serve(t, mesh, server)
	mesh.awaitDeclarations(t, 1)

	receipt := mesh.enqueue("wait", nil)
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the call never started")
	}

	r.shutdown()

	deadline := time.After(10 * time.Second)
	for {
		mesh.mu.Lock()
		handedBack := mesh.released[receipt]
		_, answered := mesh.responses[receipt]
		mesh.mu.Unlock()

		if answered {
			t.Fatal("a call that was abandoned was answered anyway")
		}
		if handedBack {
			return
		}
		select {
		case <-mesh.handedBack:
		case <-deadline:
			t.Fatal("the call was never handed back")
		}
	}
}
