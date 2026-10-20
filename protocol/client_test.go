package protocol

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// fakeMesh is the smallest thing that speaks the mesh side: it registers
// sessions, hands out queued calls to a poll, and collects what comes back.
type fakeMesh struct {
	mu       sync.Mutex
	sessions int
	declared []json.RawMessage
	// capabilities is what each session declared its server could do.
	capabilities []json.RawMessage
	previous     []string
	responses    map[string]json.RawMessage
	renewed      map[string]int
	released     []string
	refuseKey    bool
	// forgotten are session tokens mesh will no longer accept, which is how a
	// test makes a poll find its session gone.
	forgotten map[string]bool
	// terminate, when closed, ends every open event stream as mesh does when it
	// terminates a session. It is replaced so a test can do it again.
	terminate chan struct{}

	// answerWith makes one endpoint reply with a status instead of doing its
	// job, so a test can exercise what the client does with it.
	answerWith map[string]stubbedStatus
	// silentStream holds the event stream open without ever writing to it, which
	// is what a dead-but-connected hop looks like.
	silentStream bool
	// streamStatus, when set, is answered instead of opening the stream.
	streamStatus int
	// eventPolls counts how often the event stream has been opened.
	eventPolls atomic.Int64
	// releaseDelay stalls handing a delivery back, standing in for a mesh that
	// has become unreachable.
	releaseDelay time.Duration

	deleted     int
	authSeen    string
	queue       chan *envelope
	registered  chan struct{}
	pollCount   atomic.Int64
	pollWait    time.Duration
	heartbeatMS int64
}

func newFakeMesh() *fakeMesh {
	return &fakeMesh{
		forgotten:   make(map[string]bool),
		answerWith:  make(map[string]stubbedStatus),
		terminate:   make(chan struct{}),
		responses:   make(map[string]json.RawMessage),
		renewed:     make(map[string]int),
		queue:       make(chan *envelope, 8),
		registered:  make(chan struct{}, 8),
		pollWait:    20 * time.Millisecond,
		heartbeatMS: 40,
	}
}

// stubbedStatus is a status mesh will answer with, optionally with a header and
// for a limited number of requests.
type stubbedStatus struct {
	status int
	header map[string]string
	times  int
}

// answer makes path reply with status for the next times requests. A negative
// times means for ever.
func (m *fakeMesh) answer(path string, status, times int, header map[string]string) {
	m.mu.Lock()
	m.answerWith[path] = stubbedStatus{status: status, header: header, times: times}
	m.mu.Unlock()
}

// stubbed writes a stubbed answer for path, reporting whether it did.
func (m *fakeMesh) stubbed(w http.ResponseWriter, path string) bool {
	m.mu.Lock()
	stub, ok := m.answerWith[path]
	if ok && stub.times != 0 {
		if stub.times > 0 {
			stub.times--
			m.answerWith[path] = stub
		}
	} else {
		ok = false
	}
	m.mu.Unlock()

	if !ok {
		return false
	}
	for name, value := range stub.header {
		w.Header().Set(name, value)
	}
	w.WriteHeader(stub.status)
	return true
}

func (m *fakeMesh) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+pathSessions, m.createSession)
	mux.HandleFunc("DELETE "+pathSessions, func(w http.ResponseWriter, _ *http.Request) {
		m.mu.Lock()
		m.deleted++
		m.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET "+pathEvents, m.events)
	mux.HandleFunc("POST "+pathWork, m.work)
	mux.HandleFunc("POST "+pathResponses, m.respond)
	mux.HandleFunc("POST "+pathLeases, m.renew)
	mux.HandleFunc("DELETE "+pathLeases, m.release)
	return mux
}

func (m *fakeMesh) createSession(w http.ResponseWriter, r *http.Request) {
	if m.stubbed(w, "sessions") {
		return
	}
	m.mu.Lock()
	refuse := m.refuseKey
	m.authSeen = r.Header.Get("Authorization")
	m.mu.Unlock()

	if refuse {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	var req sessionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Tools == nil {
		http.Error(w, "bad session request", http.StatusBadRequest)
		return
	}

	m.mu.Lock()
	m.sessions++
	m.declared = append(m.declared, req.Tools)
	m.capabilities = append(m.capabilities, req.Capabilities)
	m.previous = append(m.previous, req.PreviousSessionToken)
	token := fmt.Sprintf("pts_s%d_secret", m.sessions)
	heartbeat := m.heartbeatMS
	m.mu.Unlock()

	select {
	case m.registered <- struct{}{}:
	default:
	}
	_ = json.NewEncoder(w).Encode(&sessionResponse{SessionToken: token, HeartbeatIntervalMS: heartbeat})
}

func (m *fakeMesh) events(w http.ResponseWriter, r *http.Request) {
	m.eventPolls.Add(1)
	if !strings.HasPrefix(r.Header.Get("Authorization"), schemeSession+" ") {
		http.Error(w, "the session is gone", http.StatusUnauthorized)
		return
	}

	m.mu.Lock()
	status, silent := m.streamStatus, m.silentStream
	m.mu.Unlock()

	if status != 0 {
		w.WriteHeader(status)
		return
	}
	if silent {
		// Connected, accepted, and never a byte written: what a black-holing hop
		// looks like.
		<-r.Context().Done()
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	flusher := w.(http.Flusher)

	m.mu.Lock()
	terminate := m.terminate
	m.mu.Unlock()

	t := time.NewTicker(time.Duration(m.heartbeatMS) * time.Millisecond / 2)
	defer t.Stop()
	for {
		if _, err := fmt.Fprintf(w, "event: %s\ndata: {}\n\n", eventHeartbeat); err != nil {
			return
		}
		flusher.Flush()
		select {
		case <-r.Context().Done():
			return
		case <-terminate:
			fmt.Fprintf(w, "event: %s\ndata: {}\n\n", eventTerminated)
			flusher.Flush()
			return
		case <-t.C:
		}
	}
}

func (m *fakeMesh) work(w http.ResponseWriter, r *http.Request) {
	m.pollCount.Add(1)
	if m.stubbed(w, "work") {
		return
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), schemeSession+" ")
	if !ok {
		http.Error(w, "the session is gone", http.StatusUnauthorized)
		return
	}

	m.mu.Lock()
	gone := m.forgotten[token]
	m.mu.Unlock()
	if gone {
		http.Error(w, "the session is gone", http.StatusUnauthorized)
		return
	}
	select {
	case <-r.Context().Done():
	case env := <-m.queue:
		_ = json.NewEncoder(w).Encode(env)
	case <-time.After(m.pollWait):
		w.WriteHeader(http.StatusNoContent)
	}
}

func receiptOf(r *http.Request) string {
	value, _ := strings.CutPrefix(r.Header.Get("Authorization"), schemeReceipt+" ")
	return value
}

func (m *fakeMesh) respond(w http.ResponseWriter, r *http.Request) {
	if m.stubbed(w, "responses") {
		return
	}
	var body responseBody
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "bad response", http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	m.responses[receiptOf(r)] = body.Response
	m.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (m *fakeMesh) renew(w http.ResponseWriter, r *http.Request) {
	if m.stubbed(w, "leases.renew") {
		return
	}
	m.mu.Lock()
	m.renewed[receiptOf(r)]++
	m.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (m *fakeMesh) release(w http.ResponseWriter, r *http.Request) {
	if m.stubbed(w, "leases.release") {
		return
	}
	m.mu.Lock()
	delay := m.releaseDelay
	m.mu.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
	}
	m.mu.Lock()
	m.released = append(m.released, receiptOf(r))
	m.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (m *fakeMesh) responseFor(receipt string) (json.RawMessage, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	raw, ok := m.responses[receipt]
	return raw, ok
}

// endStreams terminates every open event stream, as mesh does when it ends a
// session.
func (m *fakeMesh) endStreams() {
	m.mu.Lock()
	close(m.terminate)
	m.terminate = make(chan struct{})
	m.mu.Unlock()
}

// forget makes mesh stop accepting a session token, as it would once the
// session had expired or been terminated.
func (m *fakeMesh) forget(token string) {
	m.mu.Lock()
	m.forgotten[token] = true
	m.mu.Unlock()
}

// authorizationSeen reports the Authorization header of the last session
// creation.
func (m *fakeMesh) authorizationSeen() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.authSeen
}

func (m *fakeMesh) sessionCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sessions
}

func (m *fakeMesh) releasedReceipts() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.released...)
}

func queuedCall(receipt, conversation, tool string) *envelope {
	return &envelope{
		Receipt:        receipt,
		ConversationID: conversation,
		LeaseMS:        60000,
		Request: json.RawMessage(fmt.Sprintf(
			`{"jsonrpc":"2.0","id":%q,"method":"tools/call","params":{"name":%q,"arguments":{}}}`,
			"req-"+receipt, tool)),
	}
}

func echoTool() []*mcp.Tool {
	return []*mcp.Tool{{Name: "echo", Description: "Echo a message back"}}
}

func startClient(t *testing.T) (*fakeMesh, *Client) {
	t.Helper()
	mesh := newFakeMesh()
	server := httptest.NewServer(mesh.handler())
	t.Cleanup(server.Close)

	client := NewClient(server.URL, "prt_tk_TEST_secret")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = client.Close(ctx)
	})
	return mesh, client
}

func waitUntil(t *testing.T, what string, cond func() bool) {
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

// Setting tools registers a session, and a call queued behind it reaches the
// caller and its result reaches mesh.
func TestTakeAndComplete(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")

	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	defer got.Close()

	if got.ConversationID != "convo-1" {
		t.Fatalf("conversation: %q", got.ConversationID)
	}
	if got.Call.Params.Name != "echo" {
		t.Fatalf("tool: %q", got.Call.Params.Name)
	}

	result := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "you said: hello"}}}
	if err := got.Complete(ctx, result); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	raw, ok := mesh.responseFor("receipt-1")
	if !ok {
		t.Fatal("the result never reached mesh")
	}
	if !strings.Contains(string(raw), "you said: hello") {
		t.Fatalf("mesh got %s", raw)
	}
	// The reply carries the id it answers.
	if !strings.Contains(string(raw), `"req-receipt-1"`) {
		t.Fatalf("the reply lost its request id: %s", raw)
	}
}

// Nothing is read ahead. With a session registered and nobody asking, the relay
// must not be holding work it is not serving.
func TestNoWorkIsTakenUntilSomebodyAsks(t *testing.T) {
	mesh, client := startClient(t)

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")

	// Long enough for several polls, had there been any.
	time.Sleep(300 * time.Millisecond)

	if polls := mesh.pollCount.Load(); polls != 0 {
		t.Fatalf("the client polled %d times with nobody waiting for work", polls)
	}
	if len(mesh.queue) != 1 {
		t.Fatal("the queued call was taken with nobody to serve it")
	}
}

// A caller that never finishes its call cannot stop another caller taking work.
// This is the property the pooled design did not have: there is no shared slot
// to exhaust.
func TestASlowCallerDoesNotBlockOthers(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-slow", "convo-1", "echo")
	slow, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	// Deliberately never completed until the end: it stands in for a handler
	// wedged on a dependency that never answers.
	defer slow.Close()

	for i := range 20 {
		receipt := fmt.Sprintf("receipt-%d", i)
		mesh.queue <- queuedCall(receipt, "convo-1", "echo")

		next, err := client.TakeDelivery(ctx)
		if err != nil {
			t.Fatalf("call %d was not handed over: %v", i, err)
		}
		if err := next.Complete(ctx, &mcp.CallToolResult{}); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
}

// A call that is still being served keeps its lease, so mesh does not hand it to
// another relay halfway through.
func TestLeaseIsRenewedWhileWorking(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	queued := queuedCall("receipt-1", "convo-1", "echo")
	queued.LeaseMS = 100 // renews every 50ms
	mesh.queue <- queued

	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	defer got.Close()

	waitUntil(t, "the lease to be renewed", func() bool {
		mesh.mu.Lock()
		defer mesh.mu.Unlock()
		return mesh.renewed["receipt-1"] >= 2
	})
}

// Close hands back what was never finished, so another relay takes it straight
// away rather than waiting out the lease.
func TestCloseHandsBackOutstandingWork(t *testing.T) {
	mesh := newFakeMesh()
	server := httptest.NewServer(mesh.handler())
	defer server.Close()

	client := NewClient(server.URL, "prt_tk_TEST_secret")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	if _, err := client.TakeDelivery(ctx); err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}

	if err := client.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	released := mesh.releasedReceipts()
	if len(released) != 1 || released[0] != "receipt-1" {
		t.Fatalf("expected the call to be handed back, got %v", released)
	}
	mesh.mu.Lock()
	deleted := mesh.deleted
	mesh.mu.Unlock()
	if deleted != 1 {
		t.Fatalf("expected the session to be closed, got %d deletes", deleted)
	}
}

// Close after Complete is a no-op, which is what makes `defer call.Close()`
// safe to write unconditionally.
func TestCloseAfterCompleteDoesNothing(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	if err := got.Complete(ctx, &mcp.CallToolResult{}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	got.Close()
	got.Close()
	time.Sleep(100 * time.Millisecond)

	if released := mesh.releasedReceipts(); len(released) != 0 {
		t.Fatalf("a completed call was handed back: %v", released)
	}
}

// A refused key will say the same thing however often it is tried, so it is
// reported rather than retried behind the caller's back.
func TestARefusedKeyIsReportedAndSticky(t *testing.T) {
	mesh := newFakeMesh()
	mesh.refuseKey = true
	server := httptest.NewServer(mesh.handler())
	defer server.Close()

	client := NewClient(server.URL, "prt_tk_TEST_secret")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	defer client.Close(ctx)

	client.SetTools(echoTool())

	if _, err := client.TakeDelivery(ctx); err == nil {
		t.Fatal("expected the refusal to be reported")
	} else if !strings.Contains(err.Error(), "refused") {
		t.Fatalf("got %v", err)
	}

	// And again, without having gone back to mesh in between.
	before := mesh.sessionCount()
	if _, err := client.TakeDelivery(ctx); err == nil {
		t.Fatal("expected the refusal to be reported again")
	}
	if after := mesh.sessionCount(); after != before {
		t.Fatalf("a sticky refusal was retried: %d attempts became %d", before, after)
	}
}

// Changing the tool list replaces the session, handing the live one up so mesh
// never believes nothing is there.
func TestChangingToolsReplacesTheSession(t *testing.T) {
	mesh, client := startClient(t)

	client.SetTools(echoTool())
	waitUntil(t, "the first session", func() bool { return mesh.sessionCount() == 1 })

	client.SetTools([]*mcp.Tool{{Name: "restart"}})
	waitUntil(t, "a replacement session", func() bool { return mesh.sessionCount() >= 2 })

	mesh.mu.Lock()
	previous := append([]string(nil), mesh.previous...)
	declared := append([]json.RawMessage(nil), mesh.declared...)
	mesh.mu.Unlock()

	if previous[1] != "pts_s1_secret" {
		t.Fatalf("the replacement did not hand up the live session: %q", previous[1])
	}
	if !strings.Contains(string(declared[1]), "restart") {
		t.Fatalf("the replacement declared %s", declared[1])
	}
}

// Declaring the same tools again changes nothing, so a caller that refreshes on
// a timer does not churn sessions.
func TestSettingTheSameToolsIsIdempotent(t *testing.T) {
	mesh, client := startClient(t)

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	for range 5 {
		client.SetTools(echoTool())
	}
	time.Sleep(200 * time.Millisecond)

	if got := mesh.sessionCount(); got != 1 {
		t.Fatalf("re-declaring the same tools made %d sessions", got)
	}
}

// A poll that finds mesh has forgotten its session reports the fact and waits.
// Registering the replacement is the supervisor's job, and the caller is handed
// the call across it without seeing an error.
func TestAForgottenSessionIsReplacedBeforeTheCallerSeesIt(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "the first session", func() bool { return mesh.sessionCount() == 1 })

	// Mesh forgets the session the client just registered, so its next poll is
	// turned away.
	mesh.forget("pts_s1_secret")
	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")

	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("the caller saw the session being replaced: %v", err)
	}
	defer got.Close()

	if mesh.sessionCount() < 2 {
		t.Fatalf("the session was not replaced: %d registered", mesh.sessionCount())
	}
	if err := got.Complete(ctx, &mcp.CallToolResult{}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
}

// The replacement is registered by the supervisor, which notices on its own
// rather than being told by whoever found the session gone.
func TestTheSupervisorNoticesAForgottenSessionWithNoCallerWaiting(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "the first session", func() bool { return mesh.sessionCount() == 1 })

	// Nobody is in TakeDelivery, so nothing is polling. Mesh terminating the
	// session has to be noticed through the event stream.
	mesh.forget("pts_s1_secret")
	mesh.endStreams()

	waitUntil(t, "a replacement session", func() bool { return mesh.sessionCount() >= 2 })

	// And the replacement serves work.
	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	defer got.Close()
}

// Shutdown waits for work already handed out, and returns as soon as the last
// call finishes rather than on a timer.
func TestShutdownWaitsForOutstandingCalls(t *testing.T) {
	mesh := newFakeMesh()
	server := httptest.NewServer(mesh.handler())
	defer server.Close()

	client := NewClient(server.URL, "prt_tk_TEST_secret")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}

	finished := make(chan error, 1)
	go func() { finished <- client.Shutdown(ctx) }()

	// It must not return while the call is still out.
	select {
	case err := <-finished:
		t.Fatalf("Shutdown returned with a call outstanding: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	// And no further work is handed out while draining.
	if _, err := client.TakeDelivery(ctx); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("got %v, want ErrShuttingDown", err)
	}

	if err := got.Complete(ctx, &mcp.CallToolResult{}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	// Finishing the last call is what releases it, so this is prompt rather than
	// waiting out an interval.
	select {
	case err := <-finished:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Shutdown did not notice the last call finishing")
	}

	mesh.mu.Lock()
	deleted := mesh.deleted
	mesh.mu.Unlock()
	if deleted != 1 {
		t.Fatalf("expected the session to be closed, got %d deletes", deleted)
	}
}

// A shutdown whose context expires with a call still running closes anyway. The
// alternative leaves the session registered and every lease held, with nothing
// but expiry to clear them.
func TestShutdownClosesEvenWhenTheWaitExpires(t *testing.T) {
	mesh := newFakeMesh()
	server := httptest.NewServer(mesh.handler())
	defer server.Close()

	client := NewClient(server.URL, "prt_tk_TEST_secret")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	// Deliberately never finished: it stands in for work that outlives the
	// grace period a shutdown was given.
	_ = got

	brief, cancelBrief := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelBrief()

	err = client.Shutdown(brief)
	if err == nil {
		t.Fatal("expected the expired wait to be reported")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want the deadline reported", err)
	}

	// Closed regardless, so nothing is left half shut down.
	if _, err := client.TakeDelivery(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("the client was left open: %v", err)
	}
	if err := client.Close(ctx); err != nil {
		t.Fatalf("closing again should do nothing: %v", err)
	}
}

// A second Shutdown says a shutdown is under way rather than claiming the client
// is closed, which it is not yet.
func TestASecondShutdownReportsTheFirst(t *testing.T) {
	mesh := newFakeMesh()
	server := httptest.NewServer(mesh.handler())
	defer server.Close()

	client := NewClient(server.URL, "prt_tk_TEST_secret")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	defer client.Close(ctx)

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}

	first := make(chan error, 1)
	go func() { first <- client.Shutdown(ctx) }()
	waitUntil(t, "the shutdown to begin", func() bool {
		_, err := client.TakeDelivery(ctx)
		return errors.Is(err, ErrShuttingDown)
	})

	if err := client.Shutdown(ctx); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("got %v, want ErrShuttingDown", err)
	}

	if err := got.Complete(ctx, &mcp.CallToolResult{}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if err := <-first; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

// Closing with a context that has already run out is the caller asking to stop
// without telling mesh. It does so, and says nothing about what it skipped —
// the skipping is the instruction, not a failure.
func TestCloseWithAnExpiredContextSkipsMeshQuietly(t *testing.T) {
	mesh := newFakeMesh()
	server := httptest.NewServer(mesh.handler())
	defer server.Close()

	client := NewClient(server.URL, "prt_tk_TEST_secret")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	if _, err := client.TakeDelivery(ctx); err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}

	expired, cancelExpired := context.WithCancel(ctx)
	cancelExpired()

	if err := client.Close(expired); err != nil {
		t.Fatalf("an expired context is an instruction, not a failure: %v", err)
	}

	// Nothing was said to mesh, which is the point.
	if released := mesh.releasedReceipts(); len(released) != 0 {
		t.Fatalf("leases were handed back against the caller's context: %v", released)
	}
	mesh.mu.Lock()
	deleted := mesh.deleted
	mesh.mu.Unlock()
	if deleted != 0 {
		t.Fatalf("the session was closed against the caller's context: %d", deleted)
	}

	// And the client really is closed.
	if _, err := client.TakeDelivery(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("the client was left open: %v", err)
	}
}

// A failing event stream is reconnected, not answered with a new session. The
// protocol says a dropped stream is not a dead session, and registering one per
// failed stream would hammer mesh and leave it a row to expire for each.
func TestAFailingEventStreamDoesNotChurnSessions(t *testing.T) {
	mesh := newFakeMesh()
	mesh.streamStatus = http.StatusBadGateway
	server := httptest.NewServer(mesh.handler())
	defer server.Close()

	client := NewClient(server.URL, "prt_tk_TEST_secret")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	defer client.Close(ctx)

	client.SetTools(echoTool())
	waitUntil(t, "the first session", func() bool { return mesh.sessionCount() >= 1 })

	// Long enough for the stream to be retried, and far longer than an
	// unthrottled loop would need to register thousands of sessions.
	waitUntil(t, "the stream to be retried", func() bool { return mesh.eventPolls.Load() >= 2 })

	if sessions := mesh.sessionCount(); sessions > 3 {
		t.Fatalf("a failing event stream registered %d sessions", sessions)
	}
}

// A stream that opens and never writes is given up on, rather than parking the
// supervisor for good.
func TestASilentEventStreamIsGivenUpOn(t *testing.T) {
	mesh := newFakeMesh()
	mesh.heartbeatMS = 40
	mesh.silentStream = true
	server := httptest.NewServer(mesh.handler())
	defer server.Close()

	// A stream whose headers never arrive is bounded by this, not by the
	// heartbeat watchdog, which cannot start until the stream is running.
	client := NewClient(server.URL, "prt_tk_TEST_secret")
	client.establishStreamTimeout = 200 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	defer client.Close(ctx)

	client.SetTools(echoTool())
	waitUntil(t, "the stream to be retried after the watchdog fires", func() bool {
		return mesh.eventPolls.Load() >= 2
	})

	// Work still flows: the supervisor was not parked by the dead stream.
	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	got.Close()
}

// Mesh asking this relay to slow down is honoured here. Handing the pacing to the
// caller would have it re-poll at once, which is the opposite of what mesh asked.
func TestAPacedPollIsWaitedOutRatherThanReported(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	// One 429 asking for a second, then normal service.
	mesh.answer("work", http.StatusTooManyRequests, 1, map[string]string{"Retry-After": "1"})
	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")

	started := time.Now()
	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("the pacing reached the caller: %v", err)
	}
	defer got.Close()

	if waited := time.Since(started); waited < time.Second {
		t.Fatalf("the Retry-After was not honoured: returned after %v", waited)
	}
}

// A result mesh will not accept is replaced with one saying so, so the run
// waiting on the call gets a tool error rather than hanging until the lease
// lapses — and Complete returns instead of retrying for ever.
func TestAnOversizedResultBecomesAToolError(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	defer got.Close()

	// The first body is refused for its size; the substitute is accepted.
	mesh.answer("responses", http.StatusRequestEntityTooLarge, 1, nil)

	finished := make(chan error, 1)
	go func() {
		finished <- got.Complete(ctx, &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: strings.Repeat("a", 64)}},
		})
	}()

	select {
	case err := <-finished:
		if err != nil {
			t.Fatalf("Complete: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Complete retried the rejected body instead of substituting one")
	}

	raw, ok := mesh.responseFor("receipt-1")
	if !ok {
		t.Fatal("nothing was recorded for the call")
	}
	if !strings.Contains(string(raw), "too large") {
		t.Fatalf("the substitute does not say why: %s", raw)
	}
	if !strings.Contains(string(raw), `"isError":true`) {
		t.Fatalf("the substitute is not a tool error: %s", raw)
	}
}

// A result that cannot be encoded is reported rather than answered as null. The
// delivery stays ours, so the caller can Close it and let mesh redeliver.
func TestAnUnencodableResultIsReported(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	defer got.Close()

	// A channel is one of the values encoding/json refuses.
	unencodable := &mcp.CallToolResult{StructuredContent: make(chan int)}
	if err := got.Complete(ctx, unencodable); err == nil {
		t.Fatal("an unencodable result was reported as delivered")
	}
	if _, answered := mesh.responseFor("receipt-1"); answered {
		t.Fatal("mesh was sent something for a result that could not be encoded")
	}
}

// A 403 on a receipt endpoint is not mesh refusing this relay — mesh answers a
// receipt it is not holding with 409 — so it is something between us and mesh and
// is worth another attempt rather than stopping the relay.
func TestA403OnAReceiptDoesNotStopTheRelay(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}

	// One 403 from a misconfigured hop, then mesh itself.
	mesh.answer("responses", http.StatusForbidden, 1, nil)
	if err := got.Complete(ctx, &mcp.CallToolResult{}); err != nil {
		t.Fatalf("a 403 on a receipt was treated as terminal: %v", err)
	}

	// And the relay is still serving.
	mesh.queue <- queuedCall("receipt-2", "convo-1", "echo")
	next, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("the relay stopped after a 403 on a receipt: %v", err)
	}
	next.Close()
}

// A stale receipt is the fence working: another relay took the call, so this one
// is told the delivery is over and stops rather than retrying.
func TestAStaleReceiptEndsTheCall(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	defer got.Close()

	mesh.answer("responses", http.StatusConflict, -1, nil)
	if err := got.Complete(ctx, &mcp.CallToolResult{}); !errors.Is(err, ErrDeliveryOver) {
		t.Fatalf("got %v, want ErrDeliveryOver", err)
	}
}

// Complete keeps trying through mesh being briefly unwell, because a result that
// is not delivered is work done for nothing.
func TestCompleteRetriesThroughAFailure(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	defer got.Close()

	mesh.answer("responses", http.StatusInternalServerError, 1, nil)
	if err := got.Complete(ctx, &mcp.CallToolResult{}); err != nil {
		t.Fatalf("Complete gave up on one 500: %v", err)
	}
	if _, ok := mesh.responseFor("receipt-1"); !ok {
		t.Fatal("the result never landed")
	}
}

// One client asks mesh for work one request at a time. A second concurrent take
// is refused rather than opening another long poll, because a fleet of relays
// would otherwise multiply into a connection per worker.
func TestOnlyOneCallIsTakenAtATime(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	// The first take is parked waiting for work, so the poll is in flight.
	parked := make(chan error, 1)
	go func() {
		_, err := client.TakeDelivery(ctx)
		parked <- err
	}()
	waitUntil(t, "the first take to be polling", func() bool { return mesh.pollCount.Load() >= 1 })

	if _, err := client.TakeDelivery(ctx); !errors.Is(err, ErrTakeInProgress) {
		t.Fatalf("got %v, want ErrTakeInProgress", err)
	}

	// And once the first take returns, taking is free again.
	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	if err := <-parked; err != nil {
		t.Fatalf("the parked take failed: %v", err)
	}
	mesh.queue <- queuedCall("receipt-2", "convo-1", "echo")
	next, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("taking was not released: %v", err)
	}
	next.Close()
}

// What goes on the wire: the right Authorization scheme, and a renewal against
// the lease mesh granted rather than the one that was asked for.
func TestTheWireCarriesWhatTheProtocolSays(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	if got := mesh.authorizationSeen(); got != schemeBearer+" prt_tk_TEST_secret" {
		t.Fatalf("the tunnel key was not presented as a bearer token: %q", got)
	}

	// Mesh grants a shorter lease than the client asked for; the renewal has to
	// follow what it granted.
	queued := queuedCall("receipt-1", "convo-1", "echo")
	queued.LeaseMS = 100
	mesh.queue <- queued

	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	defer got.Close()

	if got.lease != 100*time.Millisecond {
		t.Fatalf("the granted lease was not taken: %v", got.lease)
	}
	waitUntil(t, "two renewals inside the granted lease", func() bool {
		mesh.mu.Lock()
		defer mesh.mu.Unlock()
		return mesh.renewed["receipt-1"] >= 2
	})
}

// A declaration mesh refuses for a reason that is not the key must reach a
// caller. A relay that silently retries for ever looks healthy and serves
// nothing.
func TestARefusedDeclarationReachesTheCaller(t *testing.T) {
	mesh := newFakeMesh()
	server := httptest.NewServer(mesh.handler())
	defer server.Close()

	client := NewClient(server.URL, "prt_tk_TEST_secret")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	defer client.Close(ctx)

	mesh.answer("sessions", http.StatusBadRequest, -1, nil)
	client.SetTools(echoTool())

	brief, cancelBrief := context.WithTimeout(ctx, 3*time.Second)
	defer cancelBrief()

	_, err := client.TakeDelivery(brief)
	if err == nil {
		t.Fatal("expected the refusal to be reported")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the caller only ever saw its own deadline: %v", err)
	}
}

// Deliveries that cannot be served as a tool call are answered or handed back, so
// mesh is not left waiting out their leases.
func TestUnservableDeliveriesAreNotLeftHeld(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	notACall := queuedCall("receipt-refused", "convo-1", "echo")
	notACall.Request = json.RawMessage(`{"jsonrpc":"2.0","id":"req-1","method":"prompts/get","params":{}}`)
	mesh.queue <- notACall
	mesh.queue <- queuedCall("receipt-good", "convo-1", "echo")

	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	defer got.Close()
	if got.receipt != "receipt-good" {
		t.Fatalf("the unservable delivery was handed to the caller: %s", got.receipt)
	}

	// It was answered rather than abandoned.
	waitUntil(t, "the refusal to be recorded", func() bool {
		_, answered := mesh.responseFor("receipt-refused")
		return answered
	})
	raw, _ := mesh.responseFor("receipt-refused")
	if !strings.Contains(string(raw), "tools/call") {
		t.Fatalf("the refusal does not say why: %s", raw)
	}
}

// Nothing the client started outlives Close.
func TestNoGoroutineOutlivesClose(t *testing.T) {
	mesh := newFakeMesh()
	server := httptest.NewServer(mesh.handler())
	defer server.Close()

	client := NewClient(server.URL, "prt_tk_TEST_secret")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	if err := got.Complete(ctx, &mcp.CallToolResult{}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	// Counted with the server shut down too, so its per-connection handlers are
	// not mistaken for the client's goroutines.
	settled := runtime.NumGoroutine()
	if err := client.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	server.Close()

	// The lease renewal, the event stream, its watchdog and the supervisor all
	// have to be gone.
	deadline := time.Now().Add(5 * time.Second)
	for {
		remaining := runtime.NumGoroutine()
		if remaining < settled {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines where %d were running before Close", remaining, settled)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// An empty declaration is a valid answer — the relay serves nothing — and must
// not be sent as a missing one, which mesh refuses with 400.
func TestAnEmptyToolListIsDeclaredAsEmpty(t *testing.T) {
	mesh, client := startClient(t)

	client.SetTools(nil)
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.mu.Lock()
	declared := string(mesh.declared[0])
	mesh.mu.Unlock()

	// An empty array, not null: mesh refuses a declaration with no tools field,
	// and null is one struct change away from being read as that.
	if declared != `{"tools":[]}` {
		t.Fatalf("serving nothing was declared as %s", declared)
	}
}

// A failed renewal is retried inside what is left of the lease, so one lost round
// trip costs margin rather than the delivery.
func TestAFailedRenewalIsRetriedBeforeTheLeaseLapses(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	// A 400ms lease: the first renewal is due at 200ms and fails, so with a
	// fixed interval the next would land at 400ms — exactly as it lapses.
	queued := queuedCall("receipt-1", "convo-1", "echo")
	queued.LeaseMS = 400
	mesh.queue <- queued
	mesh.answer("leases.renew", http.StatusInternalServerError, 1, nil)

	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	defer got.Close()

	// Two attempts inside the original 400ms: the failure, then a retry with
	// what remained rather than after another full interval.
	deadline := time.Now().Add(380 * time.Millisecond)
	for time.Now().Before(deadline) {
		mesh.mu.Lock()
		renewed := mesh.renewed["receipt-1"]
		mesh.mu.Unlock()
		if renewed >= 1 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("no renewal landed before the lease would have lapsed")
}

// Completing a call while Close releases it must not make the completer wait on
// Close's round trip. Ending a call does no I/O, so neither blocks the other.
func TestCompletingDoesNotBlockBehindClose(t *testing.T) {
	mesh := newFakeMesh()
	server := httptest.NewServer(mesh.handler())
	defer server.Close()

	client := NewClient(server.URL, "prt_tk_TEST_secret")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })

	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")
	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}

	// Releasing stalls for longer than the test allows, standing in for an
	// unreachable mesh during shutdown.
	mesh.releaseDelay = 3 * time.Second

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		_ = client.Close(ctx)
	}()

	// Whichever of the two claims the call, the other must return promptly
	// rather than waiting on the stalled release.
	done := make(chan error, 1)
	go func() { done <- got.Complete(ctx, &mcp.CallToolResult{}) }()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Complete blocked behind Close's release")
	}
	<-closed
}

// A server that refuses a call answers with a JSON-RPC error, and that error
// reaches mesh as it stands rather than flattened into a tool result.
func TestAJsonRpcErrorIsPassedOn(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })
	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")

	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	defer got.Close()

	refusal := &jsonrpc.Error{Code: -32602, Message: "invalid params", Data: json.RawMessage(`{"field":"text"}`)}
	if err := got.Fail(ctx, refusal); err != nil {
		t.Fatalf("Fail: %v", err)
	}

	raw, ok := mesh.responseFor("receipt-1")
	if !ok {
		t.Fatal("mesh was never answered")
	}

	var reply struct {
		ID    string          `json:"id"`
		Error *jsonrpc.Error  `json:"error"`
		Resul json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(raw, &reply); err != nil {
		t.Fatalf("decoding the reply: %v", err)
	}
	if reply.Resul != nil {
		t.Fatalf("an error reply carried a result: %s", raw)
	}
	if reply.Error == nil || reply.Error.Code != -32602 || reply.Error.Message != "invalid params" {
		t.Fatalf("the error did not travel: %s", raw)
	}
	if string(reply.Error.Data) != `{"field":"text"}` {
		t.Fatalf("the error's data did not travel: %s", raw)
	}
	// The id is the one mesh delivered, so mesh can pair the reply with its request.
	if reply.ID != "req-receipt-1" {
		t.Fatalf("the reply answered id %q", reply.ID)
	}
}

// Failing with nothing to report is a programming error, not an answer, so the
// delivery is left alone.
func TestFailingWithNoErrorAnswersNothing(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client.SetTools(echoTool())
	waitUntil(t, "a session", func() bool { return mesh.sessionCount() == 1 })
	mesh.queue <- queuedCall("receipt-1", "convo-1", "echo")

	got, err := client.TakeDelivery(ctx)
	if err != nil {
		t.Fatalf("TakeDelivery: %v", err)
	}
	defer got.Close()

	if err := got.Fail(ctx, nil); err == nil {
		t.Fatal("expected Fail to refuse an absent error")
	}
	if _, ok := mesh.responseFor("receipt-1"); ok {
		t.Fatal("mesh was answered anyway")
	}
}

// A declaration mesh will not take is final. The client says so rather than
// leaving a caller to retry something that can never work.
func TestADeclarationMeshRefusesIsReportedAsFinal(t *testing.T) {
	mesh, client := startClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if err := client.Failed(); err != nil {
		t.Fatalf("a fresh client reported %v", err)
	}

	mesh.answer("sessions", http.StatusBadRequest, -1, nil)
	client.SetTools(echoTool())

	if _, err := client.TakeDelivery(ctx); err == nil {
		t.Fatal("expected taking to fail")
	}
	failed := client.Failed()
	if failed == nil {
		t.Fatal("the client did not report itself failed")
	}
	if !strings.Contains(failed.Error(), "400") {
		t.Fatalf("the reason was lost: %v", failed)
	}

	// And it stays failed: asking again gives the same answer, which is what
	// stops a caller looping for ever.
	if _, err := client.TakeDelivery(ctx); err == nil {
		t.Fatal("expected taking to keep failing")
	}
	if got := client.Failed(); got == nil {
		t.Fatal("the client stopped reporting itself failed")
	}
}
