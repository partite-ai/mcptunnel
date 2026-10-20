package mcptunnel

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

// A server run over the transport declares its capabilities, and a resource
// read mesh delivers reaches it and is answered.
func TestAResourceReadIsServedOverTheTransport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mesh := newFakeMesh()
		server := echoServer()
		server.AddResource(&mcp.Resource{URI: "doc://1", Name: "doc", MIMEType: "text/plain"},
			func(_ context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
				return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: req.Params.URI, MIMEType: "text/plain", Text: "hello"}}}, nil
			})

		client := protocol.NewClient("http://mesh.test", "prt_tk_1_secret", protocol.WithHTTPClient(inprocesshttp.Client(mesh.mux)))
		ctx, cancel := context.WithCancel(context.Background())
		ran := make(chan error, 1)
		go func() { ran <- server.Run(ctx, NewTransport(client)) }()
		defer func() {
			cancel()
			<-ran
			closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer closeCancel()
			_ = client.Close(closeCtx)
		}()

		request, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0", "id": "rcp_read", "method": "resources/read",
			"params": map[string]any{"uri": "doc://1"},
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

		synctest.Wait()
		mesh.mu.Lock()
		declared := append([]json.RawMessage(nil), mesh.capabilities...)
		mesh.mu.Unlock()
		if len(declared) == 0 || !strings.Contains(string(declared[len(declared)-1]), `"resources"`) {
			t.Errorf("declared capabilities = %s", declared)
		}
	})
}
