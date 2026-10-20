package relay

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/partite-ai/mcptunnel/internal/inprocesshttp"
	"github.com/partite-ai/mcptunnel/protocol"
)

// A resource read mesh delivers is made on the server, with its _meta, and the
// contents go back as the reply. The server's capabilities were declared, which
// is what lets mesh send the read.
func TestAResourceReadIsServed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mesh := newFakeMesh()
		echo := newEchoServer()
		var metaSeen map[string]any
		echo.server.AddResource(&mcp.Resource{URI: "doc://1", Name: "doc", MIMEType: "text/plain"},
			func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
				metaSeen = req.Params.Meta
				return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: req.Params.URI, MIMEType: "text/plain", Text: "hello"}}}, nil
			})

		client := protocol.NewClient("http://mesh.test", "prt_tk_1_secret",
			protocol.WithHTTPClient(inprocesshttp.Client(mesh.handler())))
		relay := New(client, InProcess(echo.server), WithLogger(quiet()))
		ctx, cancel := context.WithCancel(context.Background())
		ran := make(chan error, 1)
		go func() { ran <- relay.Run(ctx) }()
		defer func() {
			cancel()
			<-ran
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			_ = client.Close(closeCtx)
		}()

		request, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      "rcp_read",
			"method":  "resources/read",
			"params":  map[string]any{"uri": "doc://1", "_meta": map[string]any{"com.partite/conversation": "convo-1"}},
		})
		mesh.queue <- &delivery{Receipt: "rcp_read", ConversationID: "convo-1", LeaseMS: 30_000, Request: request}

		var raw json.RawMessage
		for raw == nil {
			select {
			case <-mesh.answered:
			case <-time.After(time.Minute):
				t.Fatal("the read was not answered")
			}
			mesh.mu.Lock()
			raw = mesh.responses["rcp_read"]
			mesh.mu.Unlock()
		}
		var reply struct {
			Result *mcp.ReadResourceResult `json:"result"`
			Error  *jsonrpc.Error          `json:"error"`
		}
		if err := json.Unmarshal(raw, &reply); err != nil {
			t.Fatal(err)
		}
		if reply.Result == nil || len(reply.Result.Contents) != 1 || reply.Result.Contents[0].Text != "hello" {
			t.Fatalf("reply = %s", raw)
		}
		if metaSeen["com.partite/conversation"] != "convo-1" {
			t.Errorf("the server saw _meta %v", metaSeen)
		}

		mesh.mu.Lock()
		declared := append([]json.RawMessage(nil), mesh.capabilities...)
		mesh.mu.Unlock()
		if len(declared) == 0 || !strings.Contains(string(declared[len(declared)-1]), `"resources"`) {
			t.Errorf("declared capabilities = %s", declared)
		}
	})
}
