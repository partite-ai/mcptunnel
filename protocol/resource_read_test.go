package protocol

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/partite-ai/mcptunnel/internal/inprocesshttp"
)

func startInProcessClient(t *testing.T) (*fakeMesh, *Client) {
	t.Helper()
	mesh := newFakeMesh()
	client := NewClient("http://mesh.test", "prt_tk_TEST_secret",
		WithHTTPClient(inprocesshttp.Client(mesh.handler())))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = client.Close(ctx)
	})
	return mesh, client
}

// The server's capabilities go on the session, so mesh knows it may send reads.
func TestSessionDeclaresCapabilities(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mesh, client := startInProcessClient(t)
		client.SetCapabilities(&mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}, Resources: &mcp.ResourceCapabilities{}})
		client.SetTools(echoTool())
		<-mesh.registered

		mesh.mu.Lock()
		declared := append([]json.RawMessage(nil), mesh.capabilities...)
		mesh.mu.Unlock()
		if len(declared) != 1 || !strings.Contains(string(declared[0]), `"resources"`) {
			t.Fatalf("declared capabilities = %s", declared)
		}
	})
}

// A resource read reaches the caller as a read, and its result reaches mesh as
// the reply to the request mesh sent.
func TestTakeAndCompleteARead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mesh, client := startInProcessClient(t)
		client.SetTools(echoTool())
		<-mesh.registered

		mesh.queue <- &envelope{
			Receipt:        "receipt-read",
			ConversationID: "convo-1",
			LeaseMS:        60000,
			Request:        json.RawMessage(`{"jsonrpc":"2.0","id":"req-7","method":"resources/read","params":{"uri":"doc://1","_meta":{"k":"v"}}}`),
		}

		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		got, err := client.TakeDelivery(ctx)
		if err != nil {
			t.Fatalf("TakeDelivery: %v", err)
		}
		defer got.Close()
		if got.Read == nil || got.Call != nil {
			t.Fatalf("delivery = %+v, want a read", got)
		}
		if got.Read.Params.URI != "doc://1" || got.Read.Params.Meta["k"] != "v" {
			t.Fatalf("read params = %+v", got.Read.Params)
		}
		if err := got.Complete(ctx, &mcp.CallToolResult{}); err == nil {
			t.Error("a read was completed as a tool call")
		}

		result := &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: "doc://1", MIMEType: "text/plain", Text: "hello"}}}
		if err := got.CompleteRead(ctx, result); err != nil {
			t.Fatalf("CompleteRead: %v", err)
		}
		raw, ok := mesh.responseFor("receipt-read")
		if !ok {
			t.Fatal("mesh has no reply")
		}
		var reply struct {
			ID     string                 `json:"id"`
			Result mcp.ReadResourceResult `json:"result"`
		}
		if err := json.Unmarshal(raw, &reply); err != nil {
			t.Fatal(err)
		}
		if reply.ID != "req-7" || len(reply.Result.Contents) != 1 || reply.Result.Contents[0].Text != "hello" {
			t.Fatalf("reply = %s", raw)
		}
	})
}
