package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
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

// quiet keeps the warnings a test provokes on purpose out of its output.
func quiet() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// --- a mesh to take work from ------------------------------------------------

// fakeMesh is the tunnel end of the protocol, enough of it to hand out calls and
// collect the answers.
type fakeMesh struct {
	server *httptest.Server
	mux    *http.ServeMux
	queue  chan *delivery

	// sessionStatus, when set, is what session creation answers with instead of
	// registering one.
	sessionStatus atomic.Int64

	nextReceipt atomic.Int64

	mu           sync.Mutex
	declared     []json.RawMessage
	capabilities []json.RawMessage
	responses    map[string]json.RawMessage
	released     map[string]bool

	answered   chan string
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
	m.server = httptest.NewServer(m.handler())
	t.Cleanup(m.server.Close)
	return m
}

func newFakeMesh() *fakeMesh {
	m := &fakeMesh{
		queue:      make(chan *delivery, 64),
		responses:  make(map[string]json.RawMessage),
		released:   make(map[string]bool),
		answered:   make(chan string, 64),
		handedBack: make(chan string, 64),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /mcp/tunnel/sessions", m.createSession)
	mux.HandleFunc("DELETE /mcp/tunnel/sessions", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /mcp/tunnel/events", m.events)
	mux.HandleFunc("POST /mcp/tunnel/work", m.work)
	mux.HandleFunc("POST /mcp/tunnel/responses", m.respond)
	mux.HandleFunc("POST /mcp/tunnel/leases", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("DELETE /mcp/tunnel/leases", m.release)
	m.mux = mux
	return m
}

func (m *fakeMesh) handler() http.Handler { return m.mux }

func (m *fakeMesh) createSession(w http.ResponseWriter, r *http.Request) {
	if status := m.sessionStatus.Load(); status != 0 {
		http.Error(w, "no", int(status))
		return
	}

	var body struct {
		Tools        json.RawMessage `json:"tools"`
		Capabilities json.RawMessage `json:"capabilities"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)

	m.mu.Lock()
	m.declared = append(m.declared, body.Tools)
	m.capabilities = append(m.capabilities, body.Capabilities)
	m.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"session_token":"pts_1_secret","heartbeat_interval_ms":60000}`))
}

func (m *fakeMesh) events(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	w.(http.Flusher).Flush()
	<-r.Context().Done()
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

// awaitHandBack waits for a delivery to be given back to mesh. Releasing happens
// in the background, so nothing orders it against the end of a shutdown.
func (m *fakeMesh) awaitHandBack(t *testing.T, receipt string) {
	t.Helper()

	deadline := time.After(10 * time.Second)
	for {
		m.mu.Lock()
		done := m.released[receipt]
		m.mu.Unlock()
		if done {
			return
		}
		select {
		case <-m.handedBack:
		case <-deadline:
			t.Fatalf("%s was never handed back", receipt)
		}
	}
}

// enqueue puts one tool call on the queue and returns its receipt.
func (m *fakeMesh) enqueue(conversationID, tool string, args map[string]any) string {
	receipt := fmt.Sprintf("rcp_%d_%s", m.nextReceipt.Add(1), tool)
	params := map[string]any{"name": tool}
	if args != nil {
		params["arguments"] = args
	}
	request, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      receipt,
		"method":  "tools/call",
		"params":  params,
	})
	m.queue <- &delivery{
		Receipt:        receipt,
		ConversationID: conversationID,
		LeaseMS:        30_000,
		Request:        request,
	}
	return receipt
}

// enqueueRaw puts a call on the queue with params given as JSON, for the cases a
// map cannot express.
func (m *fakeMesh) enqueueRaw(conversationID, receipt string, params json.RawMessage) {
	request, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      receipt,
		"method":  "tools/call",
		"params":  params,
	})
	m.queue <- &delivery{Receipt: receipt, ConversationID: conversationID, LeaseMS: 30_000, Request: request}
}

// awaitReply waits for one delivery to be answered, with either a result or a
// JSON-RPC error.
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
			if reply.Result == nil && reply.Error == nil {
				t.Fatalf("the reply for %s carried neither a result nor an error: %s", receipt, raw)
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

// awaitResponse waits for the result of one delivery, failing if the delivery
// was answered with a JSON-RPC error instead.
func (m *fakeMesh) awaitResponse(t *testing.T, receipt string) *mcp.CallToolResult {
	t.Helper()
	result, rpcErr := m.awaitReply(t, receipt)
	if result == nil {
		t.Fatalf("the reply for %s was an error: %+v", receipt, rpcErr)
	}
	return result
}

func (m *fakeMesh) toolLists() []json.RawMessage {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]json.RawMessage(nil), m.declared...)
}

// --- an MCP server to front --------------------------------------------------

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

func objectSchema() *jsonschema.Schema {
	return &jsonschema.Schema{Type: "object"}
}

// echoServer answers with the text it was given, and records what reached it.
type echoServer struct {
	server *mcp.Server

	mu       sync.Mutex
	metaSeen []map[string]any
	sessions []string
}

func newEchoServer() *echoServer {
	e := &echoServer{server: mcp.NewServer(&mcp.Implementation{Name: "echo", Version: "1"}, nil)}
	e.server.AddTool(&mcp.Tool{Name: "echo", InputSchema: objectSchema()},
		func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			var args struct {
				Text string `json:"text"`
			}
			_ = json.Unmarshal(req.Params.Arguments, &args)

			e.mu.Lock()
			e.metaSeen = append(e.metaSeen, req.Params.Meta)
			e.sessions = append(e.sessions, fmt.Sprintf("%p", req.Session))
			e.mu.Unlock()

			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: args.Text}}}, nil
		})
	return e
}

func (e *echoServer) servedBy() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.sessions...)
}

func (e *echoServer) meta() []map[string]any {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]map[string]any(nil), e.metaSeen...)
}

// running is a relay under test, and how to wait for it.
type running struct {
	t      *testing.T
	client *protocol.Client
	cancel context.CancelFunc
	ran    chan error

	once     sync.Once
	returned error
}

// run starts a relay and arranges for it to be stopped when the test ends.
func run(t *testing.T, mesh *fakeMesh, dial Dial, opts ...Option) *running {
	t.Helper()

	client := protocol.NewClient(mesh.server.URL, "prt_tk_1_secret")
	relay := New(client, dial, append([]Option{WithLogger(quiet())}, opts...)...)

	ctx, cancel := context.WithCancel(context.Background())
	r := &running{t: t, client: client, cancel: cancel, ran: make(chan error, 1)}
	go func() { r.ran <- relay.Run(ctx) }()

	t.Cleanup(func() { r.stop() })
	return r
}

// wait reports what Run returned, waiting for it to return on its own.
func (r *running) wait() error {
	r.t.Helper()
	r.once.Do(func() {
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

// stop cancels the relay's context and reports what Run returned.
func (r *running) stop() error {
	r.t.Helper()
	r.cancel()
	return r.wait()
}

// --- tests -------------------------------------------------------------------

func TestTheToolsOfTheServerBeingFrontedAreDeclared(t *testing.T) {
	mesh := startFakeMesh(t)
	echo := newEchoServer()
	run(t, mesh, InProcess(echo.server))

	deadline := time.After(10 * time.Second)
	for {
		lists := mesh.toolLists()
		if len(lists) > 0 {
			if !strings.Contains(string(lists[0]), `"echo"`) {
				t.Fatalf("the tool list did not name the tool: %s", lists[0])
			}
			return
		}
		select {
		case <-time.After(20 * time.Millisecond):
		case <-deadline:
			t.Fatal("no session was ever registered")
		}
	}
}

func TestAStatelessRelayServesEveryCall(t *testing.T) {
	mesh := startFakeMesh(t)
	echo := newEchoServer()
	run(t, mesh, InProcess(echo.server), WithWorkers(4))

	receipts := make([]string, 6)
	for i := range receipts {
		receipts[i] = mesh.enqueue(fmt.Sprintf("convo-%d", i), "echo", map[string]any{"text": fmt.Sprint(i)})
	}
	for i, receipt := range receipts {
		if got := textOf(t, mesh.awaitResponse(t, receipt)); got != fmt.Sprint(i) {
			t.Fatalf("call %d answered %q", i, got)
		}
	}
}

func TestMetaTravelsToTheServer(t *testing.T) {
	mesh := startFakeMesh(t)
	echo := newEchoServer()
	run(t, mesh, InProcess(echo.server))

	mesh.enqueueRaw("convo-1", "rcp_meta", json.RawMessage(
		`{"name":"echo","arguments":{"text":"hi"},"_meta":{"partite.ai/impersonation_token":"tok-1"}}`))
	mesh.awaitResponse(t, "rcp_meta")

	seen := echo.meta()
	if len(seen) != 1 {
		t.Fatalf("expected one call, got %d", len(seen))
	}
	if seen[0]["partite.ai/impersonation_token"] != "tok-1" {
		t.Fatalf("_meta did not travel: %+v", seen[0])
	}
}

func TestAStatefulRelayGivesEachConversationItsOwnConnection(t *testing.T) {
	mesh := startFakeMesh(t)
	echo := newEchoServer()
	run(t, mesh, InProcess(echo.server), WithStateful())

	first := mesh.enqueue("convo-1", "echo", map[string]any{"text": "a"})
	mesh.awaitResponse(t, first)
	second := mesh.enqueue("convo-1", "echo", map[string]any{"text": "b"})
	mesh.awaitResponse(t, second)
	third := mesh.enqueue("convo-2", "echo", map[string]any{"text": "c"})
	mesh.awaitResponse(t, third)

	served := echo.servedBy()
	if len(served) != 3 {
		t.Fatalf("expected three calls, got %d", len(served))
	}
	if served[0] != served[1] {
		t.Fatalf("one conversation was served by two connections: %v", served)
	}
	if served[2] == served[0] {
		t.Fatalf("two conversations shared a connection: %v", served)
	}
}

func TestAStatefulRelayRunsOneCallAtATimePerConversation(t *testing.T) {
	mesh := startFakeMesh(t)

	var running, highest atomic.Int64
	started := make(chan struct{}, 2)
	release := make(chan struct{})

	server := mcp.NewServer(&mcp.Implementation{Name: "slow", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "wait", InputSchema: objectSchema()},
		func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			now := running.Add(1)
			for {
				was := highest.Load()
				if now <= was || highest.CompareAndSwap(was, now) {
					break
				}
			}
			started <- struct{}{}
			<-release
			running.Add(-1)
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil
		})

	run(t, mesh, InProcess(server), WithStateful())

	first := mesh.enqueue("convo-1", "wait", nil)
	second := mesh.enqueue("convo-1", "wait", nil)

	// The first call has to be running before the second can be waiting behind it.
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the first call never started")
	}

	// Nothing else may start while it is held.
	select {
	case <-started:
		t.Fatal("a second call for the same conversation started while the first was running")
	case <-time.After(250 * time.Millisecond):
	}

	close(release)
	mesh.awaitResponse(t, first)
	mesh.awaitResponse(t, second)

	if got := highest.Load(); got != 1 {
		t.Fatalf("a conversation ran %d calls at once", got)
	}
}

func TestAStatelessCallIsTriedOnAFreshConnection(t *testing.T) {
	mesh := startFakeMesh(t)
	echo := newEchoServer()

	var dials atomic.Int64
	dial := func(ctx context.Context) (mcp.Transport, error) {
		// The first connection a worker opens is the tool list, which has to
		// work or the relay never registers. The next one fails, the way a
		// connection that died while idle does.
		if dials.Add(1) == 2 {
			return nil, errors.New("the server is not there")
		}
		return InProcess(echo.server)(ctx)
	}

	run(t, mesh, dial, WithWorkers(1))

	receipt := mesh.enqueue("convo-1", "echo", map[string]any{"text": "still served"})
	if got := textOf(t, mesh.awaitResponse(t, receipt)); got != "still served" {
		t.Fatalf("the call was not served from a fresh connection: %q", got)
	}
}

// A replacement has none of the conversation's state, so the retry will often
// fail — but it fails with the server's own account of what is missing, which is
// worth more to the caller than a broken pipe.
func TestAStatefulCallIsTriedOnAFreshConnectionToo(t *testing.T) {
	mesh := startFakeMesh(t)
	echo := newEchoServer()

	var dials atomic.Int64
	dial := func(ctx context.Context) (mcp.Transport, error) {
		// The first connection is the tool list. The conversation's first one
		// fails, the way one that died while idle does.
		if dials.Add(1) == 2 {
			return nil, errors.New("the server is not there")
		}
		return InProcess(echo.server)(ctx)
	}

	run(t, mesh, dial, WithStateful())

	receipt := mesh.enqueue("convo-1", "echo", map[string]any{"text": "still served"})
	if got := textOf(t, mesh.awaitResponse(t, receipt)); got != "still served" {
		t.Fatalf("the call was not served from a fresh connection: %q", got)
	}
}

func TestAnUnreachableServerStillAnswersTheCaller(t *testing.T) {
	mesh := startFakeMesh(t)
	echo := newEchoServer()

	var listed atomic.Bool
	dial := func(ctx context.Context) (mcp.Transport, error) {
		if listed.CompareAndSwap(false, true) {
			return InProcess(echo.server)(ctx)
		}
		return nil, errors.New("the server is not there")
	}

	run(t, mesh, dial, WithWorkers(1))

	receipt := mesh.enqueue("convo-1", "echo", map[string]any{"text": "hi"})
	result := mesh.awaitResponse(t, receipt)
	if !result.IsError {
		t.Fatalf("expected an error result, got %+v", result)
	}
	if got := textOf(t, result); !strings.Contains(got, "could not be reached") {
		t.Fatalf("the error result did not say what went wrong: %q", got)
	}
}

func TestAnErrorFromTheServerIsNotRetried(t *testing.T) {
	mesh := startFakeMesh(t)
	echo := newEchoServer()

	var dials atomic.Int64
	dial := func(ctx context.Context) (mcp.Transport, error) {
		dials.Add(1)
		return InProcess(echo.server)(ctx)
	}

	run(t, mesh, dial, WithWorkers(1))

	// A tool the server does not have is answered by the server, so the
	// connection is fine and trying another would only ask the same question.
	mesh.enqueue("convo-1", "echo", map[string]any{"text": "warm"})
	missing := mesh.enqueue("convo-1", "absent", nil)

	// And the server's answer travels as the server gave it: a JSON-RPC error,
	// not a tool result this relay wrote on its behalf.
	result, rpcErr := mesh.awaitReply(t, missing)
	if result != nil {
		t.Fatalf("the server's error was flattened into a result: %+v", result)
	}
	if rpcErr == nil || !strings.Contains(rpcErr.Message, "absent") {
		t.Fatalf("the server's error did not travel: %+v", rpcErr)
	}

	// One for the tool list, one for the worker.
	if got := dials.Load(); got != 2 {
		t.Fatalf("expected two connections, got %d", got)
	}
}

func TestACallAlreadyRunningFinishesAfterTheContextIsCancelled(t *testing.T) {
	mesh := startFakeMesh(t)

	started := make(chan struct{})
	server := mcp.NewServer(&mcp.Implementation{Name: "slow", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "wait", InputSchema: objectSchema()},
		func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			close(started)
			select {
			case <-time.After(300 * time.Millisecond):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "finished"}}}, nil
		})

	relay := run(t, mesh, InProcess(server), WithWorkers(1), WithShutdownGrace(5*time.Second))

	receipt := mesh.enqueue("convo-1", "wait", nil)
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the call never started")
	}

	if err := relay.stop(); err != nil {
		t.Fatalf("Run reported %v", err)
	}
	if got := textOf(t, mesh.awaitResponse(t, receipt)); got != "finished" {
		t.Fatalf("the call did not finish: %q", got)
	}
}

func TestACallStillRunningWhenTheGraceRunsOutIsHandedBack(t *testing.T) {
	mesh := startFakeMesh(t)

	started := make(chan struct{})
	server := mcp.NewServer(&mcp.Implementation{Name: "stuck", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "wait", InputSchema: objectSchema()},
		func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		})

	relay := run(t, mesh, InProcess(server), WithWorkers(1), WithShutdownGrace(100*time.Millisecond))

	receipt := mesh.enqueue("convo-1", "wait", nil)
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the call never started")
	}

	if err := relay.stop(); err != nil {
		t.Fatalf("Run reported %v", err)
	}

	mesh.awaitHandBack(t, receipt)

	mesh.mu.Lock()
	_, answered := mesh.responses[receipt]
	mesh.mu.Unlock()
	if answered {
		t.Fatal("a call that was cancelled was answered anyway")
	}
}

func TestARefusedKeyStopsTheRelay(t *testing.T) {
	mesh := startFakeMesh(t)
	mesh.sessionStatus.Store(http.StatusUnauthorized)

	echo := newEchoServer()
	relay := run(t, mesh, InProcess(echo.server))

	// Run returns on its own: nothing this relay does will make mesh accept the
	// key, so there is nothing to wait for.
	err := relay.wait()
	if !errors.Is(err, protocol.ErrUnauthorized) {
		t.Fatalf("expected the refused key to be reported, got %v", err)
	}
}

func TestAServerThatCannotBeReachedAtStartupFailsRun(t *testing.T) {
	mesh := startFakeMesh(t)

	dial := func(context.Context) (mcp.Transport, error) {
		return nil, errors.New("nothing is listening")
	}

	client := protocol.NewClient(mesh.server.URL, "prt_tk_1_secret")
	relay := New(client, dial, WithLogger(quiet()))

	err := relay.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "nothing is listening") {
		t.Fatalf("expected Run to report the unreachable server, got %v", err)
	}
	if lists := mesh.toolLists(); len(lists) != 0 {
		t.Fatalf("a relay that cannot list its tools registered anyway: %v", lists)
	}
}

// cutOnCall wraps the nth connection a dial hands out so that it cannot carry a
// tool call: the handshake succeeds and then the write fails, which is what a
// connection that died while idle looks like from this end.
func cutOnCall(inner Dial, nth int64) Dial {
	var dials atomic.Int64
	return func(ctx context.Context) (mcp.Transport, error) {
		transport, err := inner(ctx)
		if err != nil {
			return nil, err
		}
		if dials.Add(1) == nth {
			return &cutTransport{inner: transport}, nil
		}
		return transport, nil
	}
}

type cutTransport struct{ inner mcp.Transport }

func (t *cutTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &cutConnection{Connection: conn}, nil
}

type cutConnection struct{ mcp.Connection }

func (c *cutConnection) Write(ctx context.Context, msg jsonrpc.Message) error {
	if req, ok := msg.(*jsonrpc.Request); ok && req.Method == "tools/call" {
		return io.ErrClosedPipe
	}
	return c.Connection.Write(ctx, msg)
}

// The retry exists for a connection that is finished with, not for a server that
// said no. A connection that cannot carry a call is the case it was written for.
func TestADeadConnectionIsReplacedAndTheCallRetried(t *testing.T) {
	mesh := startFakeMesh(t)
	echo := newEchoServer()

	// The first connection lists the tools; the second is the worker's, and is
	// the one that cannot carry a call.
	run(t, mesh, cutOnCall(InProcess(echo.server), 2), WithWorkers(1))

	receipt := mesh.enqueue("convo-1", "echo", map[string]any{"text": "served"})
	if got := textOf(t, mesh.awaitResponse(t, receipt)); got != "served" {
		t.Fatalf("the call was not retried on a fresh connection: %q", got)
	}
}

func TestADeadStatefulConnectionIsReplacedAndTheCallRetried(t *testing.T) {
	mesh := startFakeMesh(t)
	echo := newEchoServer()

	run(t, mesh, cutOnCall(InProcess(echo.server), 2), WithStateful())

	receipt := mesh.enqueue("convo-1", "echo", map[string]any{"text": "served"})
	if got := textOf(t, mesh.awaitResponse(t, receipt)); got != "served" {
		t.Fatalf("the call was not retried on a fresh connection: %q", got)
	}
}

// A declaration mesh will never accept is final. The relay stops rather than
// asking again for ever, which would leave it up, quiet and serving nothing.
func TestADeclarationMeshRefusesStopsTheRelay(t *testing.T) {
	mesh := startFakeMesh(t)
	mesh.sessionStatus.Store(http.StatusBadRequest)

	echo := newEchoServer()
	relay := run(t, mesh, InProcess(echo.server))

	err := relay.wait()
	if err == nil {
		t.Fatal("expected Run to report the refused declaration")
	}
	if !strings.Contains(err.Error(), "400") {
		t.Fatalf("the reason was lost: %v", err)
	}
}

// Mesh renews a lease for as long as the work is in hand, so a tool that never
// answers would hold its worker for the life of the process.
func TestACallThatRunsTooLongIsGivenUpOn(t *testing.T) {
	mesh := startFakeMesh(t)

	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })

	server := mcp.NewServer(&mcp.Implementation{Name: "slow", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "hang", InputSchema: objectSchema()},
		func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			select {
			case <-hold:
			case <-ctx.Done():
			}
			return nil, errors.New("never answered")
		})
	server.AddTool(&mcp.Tool{Name: "echo", InputSchema: objectSchema()},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "still here"}}}, nil
		})

	run(t, mesh, InProcess(server), WithWorkers(1), WithCallTimeout(150*time.Millisecond))

	stuck := mesh.enqueue("convo-1", "hang", nil)
	result := mesh.awaitResponse(t, stuck)
	if !result.IsError {
		t.Fatalf("expected an error result, got %+v", result)
	}
	if got := textOf(t, result); !strings.Contains(got, "given up on") {
		t.Fatalf("the result did not say it timed out: %q", got)
	}

	// And the worker is back in service rather than lost to the hung call.
	next := mesh.enqueue("convo-1", "echo", nil)
	if got := textOf(t, mesh.awaitResponse(t, next)); got != "still here" {
		t.Fatalf("the worker did not recover: %q", got)
	}
}

// Taking a call is handing it to a worker, so the number of workers is the
// number of calls that can be running.
func TestNoMoreCallsRunAtOnceThanThereAreWorkers(t *testing.T) {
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

	run(t, mesh, InProcess(server), WithWorkers(2))

	receipts := make([]string, 8)
	for i := range receipts {
		receipts[i] = mesh.enqueue(fmt.Sprintf("convo-%d", i), "count", nil)
	}
	for _, receipt := range receipts {
		mesh.awaitResponse(t, receipt)
	}

	if got := highest.Load(); got > 2 {
		t.Fatalf("%d calls ran at once with two workers", got)
	}
}

// A conversation that has gone quiet gives its connection back, and a later call
// for it starts a new one.
func TestAQuietConversationGivesUpItsConnection(t *testing.T) {
	mesh := startFakeMesh(t)
	echo := newEchoServer()
	run(t, mesh, InProcess(echo.server), WithStateful(), WithIdleTimeout(50*time.Millisecond))

	first := mesh.enqueue("convo-1", "echo", map[string]any{"text": "a"})
	mesh.awaitResponse(t, first)

	// Long enough for the idle timeout to retire the worker.
	time.Sleep(300 * time.Millisecond)

	second := mesh.enqueue("convo-1", "echo", map[string]any{"text": "b"})
	mesh.awaitResponse(t, second)

	served := echo.servedBy()
	if len(served) != 2 {
		t.Fatalf("expected two calls, got %d", len(served))
	}
	if served[0] == served[1] {
		t.Fatalf("the retired connection was used again: %v", served)
	}
}

// --- the child's environment -------------------------------------------------

func envOf(t *testing.T, opts ...SpawnOption) map[string]string {
	t.Helper()

	s := &spawning{}
	for _, opt := range opts {
		opt(s)
	}
	entries := s.environ()
	if entries == nil {
		// exec reads nil as "inherit everything", which is the one answer this
		// must never give.
		t.Fatal("environ returned nil")
	}

	out := make(map[string]string, len(entries))
	for _, entry := range entries {
		name, value, _ := strings.Cut(entry, "=")
		out[name] = value
	}
	return out
}

func TestAChildGetsWhatItNeedsToRunAndNothingElse(t *testing.T) {
	t.Setenv("PATH", "/usr/bin")
	t.Setenv("PARTITE_TUNNEL_TOKEN", "prt_tk_1_secret")
	t.Setenv("AUTH_HEADER", "Bearer prt_tk_1_secret")

	env := envOf(t)

	if env["PATH"] != "/usr/bin" {
		t.Fatalf("the child cannot run without PATH: %v", env)
	}
	if _, ok := env["PARTITE_TUNNEL_TOKEN"]; ok {
		t.Fatal("the child was given the relay's token")
	}
	// The case a deny-list missed: a credential inside another variable.
	if _, ok := env["AUTH_HEADER"]; ok {
		t.Fatal("the child was given a variable carrying the relay's token")
	}
}

func TestAChildGetsOnlyTheVariablesItIsNamed(t *testing.T) {
	t.Setenv("PATH", "/usr/bin")
	t.Setenv("WANTED", "yes")
	t.Setenv("UNWANTED", "no")

	env := envOf(t, SpawnPassEnv("WANTED"))

	if env["WANTED"] != "yes" {
		t.Fatalf("a named variable was not passed: %v", env)
	}
	if _, ok := env["UNWANTED"]; ok {
		t.Fatal("an unnamed variable was passed")
	}
}

func TestAFixedValueWinsOverTheOneThisProcessHas(t *testing.T) {
	t.Setenv("PATH", "/usr/bin")
	t.Setenv("API_KEY", "the relay's")

	env := envOf(t, SpawnPassEnv("API_KEY"), SpawnEnv("API_KEY", "the child's"))

	if env["API_KEY"] != "the child's" {
		t.Fatalf("the fixed value did not win: %v", env)
	}
}

func TestAChildCanBeGivenNothingAtAll(t *testing.T) {
	t.Setenv("PATH", "/usr/bin")

	env := envOf(t, SpawnWithoutBaseEnv())
	if len(env) != 0 {
		t.Fatalf("expected an empty environment, got %v", env)
	}

	env = envOf(t, SpawnWithoutBaseEnv(), SpawnEnv("ONLY", "this"))
	if len(env) != 1 || env["ONLY"] != "this" {
		t.Fatalf("expected only the fixed variable, got %v", env)
	}
}

// watchedTransport records the methods a connection sends, so a test can see
// what a session asked the server for.
type watchedTransport struct {
	inner mcp.Transport
	sent  *methodLog
}

type methodLog struct {
	mu       sync.Mutex
	byDial   [][]string
	current  int
	finished bool
}

func (l *methodLog) open() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.byDial = append(l.byDial, nil)
	return len(l.byDial) - 1
}

func (l *methodLog) record(dial int, method string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.byDial[dial] = append(l.byDial[dial], method)
}

func (l *methodLog) sentOn(dial int) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	if dial >= len(l.byDial) {
		return nil
	}
	return append([]string(nil), l.byDial[dial]...)
}

func (l *methodLog) dials() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.byDial)
}

func watchMethods(inner Dial, sent *methodLog) Dial {
	return func(ctx context.Context) (mcp.Transport, error) {
		transport, err := inner(ctx)
		if err != nil {
			return nil, err
		}
		return &watchedTransport{inner: transport, sent: sent}, nil
	}
}

func (t *watchedTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &watchedConnection{Connection: conn, sent: t.sent, dial: t.sent.open()}, nil
}

type watchedConnection struct {
	mcp.Connection
	sent *methodLog
	dial int
}

func (c *watchedConnection) Write(ctx context.Context, msg jsonrpc.Message) error {
	if req, ok := msg.(*jsonrpc.Request); ok {
		c.sent.record(c.dial, req.Method)
	}
	return c.Connection.Write(ctx, msg)
}

// A session opened only to read the tool list must not subscribe to changes to
// it. A server that announces its list whenever something connects would
// otherwise have the relay open a session to find out what changed, be told
// again, and open another, for ever — a fresh child process every time.
func TestASessionOpenedToListDoesNotSubscribeToChanges(t *testing.T) {
	mesh := startFakeMesh(t)
	echo := newEchoServer()

	sent := &methodLog{}
	run(t, mesh, watchMethods(InProcess(echo.server), sent), WithWorkers(1))

	// The first connection is the tool listing done at startup.
	deadline := time.After(10 * time.Second)
	for sent.dials() == 0 {
		select {
		case <-time.After(10 * time.Millisecond):
		case <-deadline:
			t.Fatal("the relay never connected")
		}
	}
	if lists := mesh.toolLists(); len(lists) == 0 {
		t.Fatal("nothing was declared")
	}

	for _, method := range sent.sentOn(0) {
		if method == "subscriptions/listen" {
			t.Fatalf("the listing session subscribed to tool list changes: %v", sent.sentOn(0))
		}
	}

	// A session that serves calls does subscribe: it is the one that will still
	// be there when something changes.
	receipt := mesh.enqueue("convo-1", "echo", map[string]any{"text": "hi"})
	mesh.awaitResponse(t, receipt)

	var subscribed bool
	for _, method := range sent.sentOn(1) {
		if method == "subscriptions/listen" {
			subscribed = true
		}
	}
	if !subscribed {
		t.Fatalf("the serving session did not subscribe: %v", sent.sentOn(1))
	}
}
