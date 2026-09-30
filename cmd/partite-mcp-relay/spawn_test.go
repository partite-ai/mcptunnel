package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/partite-ai/mcptunnel"
)

// helperEnv makes the test binary re-execute itself as a minimal stdio MCP
// server, which is the standard way to test subprocess handling without shipping
// a fixture.
const helperEnv = "PARTITE_RELAY_TEST_HELPER"

func TestMain(m *testing.M) {
	if os.Getenv(helperEnv) == "1" {
		runHelperServer()
		return
	}
	os.Exit(m.Run())
}

// runHelperServer answers initialize, tools/list and tools/call over stdio.
func runHelperServer() {
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)

	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var request struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params struct {
				Name string `json:"name"`
			} `json:"params"`
		}
		if err := json.Unmarshal([]byte(line), &request); err != nil {
			continue
		}
		if len(request.ID) == 0 {
			continue // a notification
		}

		var result string
		switch request.Method {
		case "initialize":
			result = `{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"helper","version":"1"}}`
		case "tools/list":
			result = `{"tools":[{"name":"helper_echo","description":"Echo","inputSchema":{"type":"object"}}]}`
		case "tools/call":
			result = fmt.Sprintf(`{"content":[{"type":"text","text":"helper served %s"}]}`, request.Params.Name)
		case "announce_tool_change":
			// A notification, which has no id and nothing waiting for it.
			fmt.Println(`{"jsonrpc":"2.0","method":"notifications/tools/list_changed"}`)
			result = `{}`
		default:
			result = `{}`
		}
		fmt.Printf(`{"jsonrpc":"2.0","id":%s,"result":%s}`+"\n", request.ID, result)
	}
}

func helperSpawnConfig() *SpawnConfig {
	return &SpawnConfig{
		Command:    os.Args[0],
		Args:       []string{"-test.run=TestNothingMatchesThisName"},
		Env:        map[string]string{helperEnv: "1"},
		TargetPool: TargetPool{Stateful: true, Pool: 4, IdleTimeout: time.Minute},
	}
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
}

// Inventory runs a real MCP client session against the child, which is how the
// relay learns what to declare without keeping a tool list by hand.
func TestSpawnInventoriesTheChild(t *testing.T) {
	target := newSpawnTarget(helperSpawnConfig(), nil, testLogger())
	defer target.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	declaration, err := target.Inventory(ctx)
	if err != nil {
		t.Fatalf("Inventory: %v", err)
	}
	if declaration.Tools == nil || len(declaration.Tools.Tools) != 1 {
		t.Fatalf("expected one tool, got %+v", declaration.Tools)
	}
	if !strings.Contains(string(declaration.Tools.Tools[0]), "helper_echo") {
		t.Fatalf("expected the helper's tool, got %s", declaration.Tools.Tools[0])
	}
}

// Serving relays bytes to the child and correlates the reply by JSON-RPC id.
func TestSpawnServesAMessage(t *testing.T) {
	target := newSpawnTarget(helperSpawnConfig(), nil, testLogger())
	defer target.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	reply, err := target.Serve(ctx, &mcptunnel.Envelope{
		ConversationID: "session_1",
		Request:        json.RawMessage(`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"helper_echo"}}`),
	})
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	if !strings.Contains(string(reply.Response), "helper served helper_echo") {
		t.Fatalf("expected the child's reply, got %s", reply.Response)
	}
	if !strings.Contains(string(reply.Response), `"id":5`) {
		t.Fatalf("expected the reply to carry the request's id, got %s", reply.Response)
	}
}

// A stateful target gives each conversation an instance of its own, because that
// is where the state it holds lives.
func TestSpawnStatefulUsesAChildPerConversation(t *testing.T) {
	target := newSpawnTarget(helperSpawnConfig(), nil, testLogger())
	defer target.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for _, conversationID := range []string{"convo_a", "convo_b"} {
		if _, err := target.Serve(ctx, &mcptunnel.Envelope{
			ConversationID: conversationID,
			Request:        json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`),
		}); err != nil {
			t.Fatalf("Serve for %s: %v", conversationID, err)
		}
	}

	if children := target.children.count(); children != 2 {
		t.Fatalf("expected a child per conversation, got %d", children)
	}
}

// A stateless target pools its children, so a second conversation reuses the one
// the first finished with. Nothing is keyed, so nothing leaks: nothing is held.
func TestSpawnStatelessReusesAChild(t *testing.T) {
	cfg := helperSpawnConfig()
	cfg.Stateful = false

	target := newSpawnTarget(cfg, nil, testLogger())
	defer target.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for _, conversationID := range []string{"convo_a", "convo_b"} {
		if _, err := target.Serve(ctx, &mcptunnel.Envelope{
			ConversationID: conversationID,
			Request:        json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`),
		}); err != nil {
			t.Fatalf("Serve for %s: %v", conversationID, err)
		}
	}

	if children := target.children.count(); children != 1 {
		t.Fatalf("expected the pool to reuse one child, got %d", children)
	}
}

// A full pool makes the caller wait rather than refusing it. That wait is the
// backpressure: it runs on the stream reader, so mesh blocks on the write and
// claims nothing more.
func TestSpawnWaitsWhenThePoolIsFull(t *testing.T) {
	cfg := helperSpawnConfig()
	cfg.Pool = 1

	target := newSpawnTarget(cfg, nil, testLogger())
	defer target.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// The first conversation takes the only instance and keeps it: a stateful
	// instance stays bound to its conversation.
	if _, err := target.Serve(ctx, &mcptunnel.Envelope{
		ConversationID: "convo_a",
		Request:        json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`),
	}); err != nil {
		t.Fatalf("Serve: %v", err)
	}

	waitCtx, cancelWait := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancelWait()

	_, err := target.Serve(waitCtx, &mcptunnel.Envelope{
		ConversationID: "convo_b",
		Request:        json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`),
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the second conversation to wait for an instance, got %v", err)
	}
}

// A notification needs no reply, so nothing waits for one.
func TestSpawnReturnsNoReplyForANotification(t *testing.T) {
	target := newSpawnTarget(helperSpawnConfig(), nil, testLogger())
	defer target.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	reply, err := target.Serve(ctx, &mcptunnel.Envelope{
		ConversationID: "session_1",
		Request:        json.RawMessage(`{"jsonrpc":"2.0","method":"notifications/initialized"}`),
	})
	if err != nil {
		t.Fatalf("Serve: %v", err)
	}
	if reply != nil {
		t.Fatalf("expected no reply, got %+v", reply)
	}
}

// A spawned server is often software the relay's operator did not write, and it
// inherits the environment. Holding the relay's token is the whole authorization
// to attach, so the child must not be handed one.
func TestChildEnvironWithholdsTheRelaysCredentials(t *testing.T) {
	t.Setenv(tokenEnv, "ptk_ABC123_averylongsecretvalue")
	t.Setenv("RELAY_SHARED_SECRET", "another-long-shared-secret")
	t.Setenv("PATH_TO_KEEP", "/usr/local/bin")
	t.Setenv("SHORT", "abc")

	environ := childEnviron([]string{"another-long-shared-secret", "abc"})

	for _, entry := range environ {
		name, value, _ := strings.Cut(entry, "=")
		if name == tokenEnv {
			t.Error("the child was given the relay's token")
		}
		if value == "another-long-shared-secret" {
			t.Errorf("the child was given a configured secret through %s", name)
		}
	}

	var keptPath, keptShort bool
	for _, entry := range environ {
		switch entry {
		case "PATH_TO_KEEP=/usr/local/bin":
			keptPath = true
		case "SHORT=abc":
			// A short value is not treated as a credential: too likely to match
			// something ordinary and break the child.
			keptShort = true
		}
	}
	if !keptPath {
		t.Error("the child lost an ordinary variable")
	}
	if !keptShort {
		t.Error("a short value was scrubbed, which risks breaking the child for nothing")
	}
}

// A changed tool list has to reach mesh, and the only way a new declaration gets
// up is a fresh attach — so the child's notification has to be noticed.
func TestSpawnReportsAToolListChange(t *testing.T) {
	target := newSpawnTarget(helperSpawnConfig(), nil, testLogger())
	defer target.Close()

	changed := make(chan struct{}, 1)
	target.OnToolsChanged(func() {
		select {
		case changed <- struct{}{}:
		default:
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// The helper answers this by emitting the notification.
	if _, err := target.Serve(ctx, &mcptunnel.Envelope{
		ConversationID: "convo_a",
		Request:        json.RawMessage(`{"jsonrpc":"2.0","id":1,"method":"announce_tool_change"}`),
	}); err != nil {
		t.Fatalf("Serve: %v", err)
	}

	select {
	case <-changed:
	case <-time.After(10 * time.Second):
		t.Fatal("the relay did not notice the server's tools/list_changed")
	}
}
