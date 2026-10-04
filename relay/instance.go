package relay

import (
	"context"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/partite-ai/mcp-lite/client"
)

// instance is one connection to the MCP server being fronted, with the right to
// replace it.
//
// One worker owns an instance for the whole of its life, so nothing here locks.
// The connection is opened on the first call rather than up front, which is what
// lets a worker sit idle without a process or a socket behind it.
type instance struct {
	relay   *Relay
	session *client.Session
}

func (r *Relay) newInstance() *instance {
	return &instance{relay: r}
}

// callTool makes one call, connecting first if there is no connection.
func (i *instance) callTool(ctx context.Context, params *mcp.CallToolParams) (*mcp.CallToolResult, error) {
	if err := i.connect(ctx); err != nil {
		return nil, err
	}
	return i.session.CallTool(ctx, params)
}

// readResource reads one resource, connecting first if there is no connection.
func (i *instance) readResource(ctx context.Context, params *mcp.ReadResourceParams) (*mcp.ReadResourceResult, error) {
	if err := i.connect(ctx); err != nil {
		return nil, err
	}
	return i.session.ReadResource(ctx, params)
}

func (i *instance) connect(ctx context.Context) error {
	if i.session != nil {
		return nil
	}
	session, err := i.relay.connectToServe(ctx)
	if err != nil {
		return err
	}
	i.session = session
	return nil
}

// drop closes the connection, so the next call opens a fresh one. It is safe to
// call when there is none.
func (i *instance) drop() {
	if i.session == nil {
		return
	}
	_ = i.session.Close()
	i.session = nil
}
