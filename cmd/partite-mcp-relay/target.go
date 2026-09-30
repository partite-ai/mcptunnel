package main

import (
	"context"

	"github.com/partite-ai/mcptunnel"
)

// Target is the inward leg of an attachment: how the relay reaches the MCP
// server it fronts.
//
// Serving stays close to a byte relay rather than re-originating requests, so
// _meta, Mcp-Method, Mcp-Name and anything else mesh sends arrive intact.
// Inventory is the exception: it runs a real MCP client session, because
// negotiating a version and listing tools is exactly what a client is for.
type Target interface {
	// Inventory reports what the fronted server serves.
	Inventory(ctx context.Context) (*mcptunnel.Declaration, error)

	// Serve delivers one message and returns the reply. A nil reply means the
	// message was a notification and needs no response.
	//
	// It blocks while every instance is busy. A target holds a bounded number of
	// them and each serves one message at a time, so waiting here is what stops
	// the relay reading the stream, which is what stops mesh claiming more work.
	Serve(ctx context.Context, env *mcptunnel.Envelope) (*mcptunnel.ResponseEnvelope, error)

	// Close shuts the target down.
	Close()

	// OnToolsChanged registers what to do when the fronted server reports its
	// tool list changed. A target with no way to hear about it does nothing.
	OnToolsChanged(fn func())

	// Describe names the target for logs.
	Describe() string
}
