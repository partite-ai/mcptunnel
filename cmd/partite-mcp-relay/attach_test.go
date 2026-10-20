package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// serveEnv asks the test binary to be an MCP server on stdio instead of running
// tests, which is how the spawn target gets something real to launch.
const serveEnv = "PARTITE_RELAY_TEST_SERVE"

func TestMain(m *testing.M) {
	if os.Getenv(serveEnv) != "" {
		serveOverStdio()
		return
	}
	os.Exit(m.Run())
}

func testServer() *mcp.Server {
	server := mcp.NewServer(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	server.AddTool(&mcp.Tool{Name: "echo", InputSchema: &jsonschema.Schema{Type: "object"}},
		func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil
		})
	return server
}

func serveOverStdio() {
	if err := testServer().Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		os.Exit(1)
	}
}

func quiet() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestSpawningReachesTheServerAndListsItsTools(t *testing.T) {
	a := &Attachment{Spawn: &SpawnConfig{
		Command: os.Args[0],
		// The child gets what it is named and nothing else, so the variable that
		// turns the test binary into a server has to be named here.
		Env: map[string]string{serveEnv: "1"},
	}}

	dial, closeTarget := dialFor(a, quiet())
	defer closeTarget()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tools, _, err := toolsOf(ctx, dial)
	if err != nil {
		t.Fatalf("listing a spawned server's tools: %v", err)
	}
	if len(tools) != 1 || tools[0].Name != "echo" {
		t.Fatalf("got %+v", tools)
	}
}

func TestForwardingReachesTheServerAndSendsItsHeaders(t *testing.T) {
	var seen string
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return testServer() }, nil)
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("X-Partite-Relay-Secret"); got != "" {
			seen = got
		}
		handler.ServeHTTP(w, r)
	}))
	defer app.Close()

	a := &Attachment{Forward: &ForwardConfig{
		URL:     app.URL,
		Headers: map[string]string{"X-Partite-Relay-Secret": "shared"},
	}}

	dial, closeTarget := dialFor(a, quiet())
	defer closeTarget()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tools, _, err := toolsOf(ctx, dial)
	if err != nil {
		t.Fatalf("listing a forwarded server's tools: %v", err)
	}
	if len(tools) != 1 || tools[0].Name != "echo" {
		t.Fatalf("got %+v", tools)
	}
	// The configured headers are how an application recognises its relay.
	if seen != "shared" {
		t.Fatalf("the configured header was not sent: %q", seen)
	}
}

// A spawned child is given what it needs to run and what it is named, and not
// the relay's own credential.
func TestASpawnedChildDoesNotInheritTheRelaysCredential(t *testing.T) {
	t.Setenv("PARTITE_RELAY_TOKEN", "prt_tk_1_secret")
	t.Setenv("PATH", os.Getenv("PATH"))

	a := &Attachment{Spawn: &SpawnConfig{Command: "true", PassEnv: []string{"WANTED"}}}
	t.Setenv("WANTED", "yes")

	dial, closeTarget := dialFor(a, quiet())
	defer closeTarget()

	transport, err := dial(context.Background())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	command, ok := transport.(*mcp.CommandTransport)
	if !ok {
		t.Fatalf("expected a command transport, got %T", transport)
	}

	env := map[string]string{}
	for _, entry := range command.Command.Env {
		name, value, _ := cut(entry)
		env[name] = value
	}

	if _, leaked := env["PARTITE_RELAY_TOKEN"]; leaked {
		t.Fatal("the child was given the relay's credential")
	}
	if env["WANTED"] != "yes" {
		t.Fatalf("a named variable was not passed: %v", env)
	}
	if env["PATH"] == "" {
		t.Fatalf("the child cannot run without PATH: %v", env)
	}
}

func cut(entry string) (string, string, bool) {
	for i := range entry {
		if entry[i] == '=' {
			return entry[:i], entry[i+1:], true
		}
	}
	return entry, "", false
}
