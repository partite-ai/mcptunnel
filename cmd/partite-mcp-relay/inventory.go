package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/partite-ai/mcptunnel"
)

// inventoryVia runs a real MCP client session against a target to list its
// tools.
//
// Serving is a byte relay, but inventory is not: negotiating a version and
// listing tools is what a client is for, and doing it with the SDK means the
// relay tracks whatever the spec does without its own handshake code.
func inventoryVia(ctx context.Context, transport mcp.Transport) (*mcptunnel.Declaration, error) {
	client := mcp.NewClient(&mcp.Implementation{
		Name:    "partite-mcp-relay",
		Version: version,
	}, nil)

	session, err := client.Connect(ctx, transport, nil)
	if err != nil {
		return nil, fmt.Errorf("connecting to the application: %w", err)
	}
	defer session.Close()

	var tools []json.RawMessage
	for tool, err := range session.Tools(ctx, nil) {
		if err != nil {
			return nil, fmt.Errorf("listing the application's tools: %w", err)
		}
		raw, err := json.Marshal(tool)
		if err != nil {
			return nil, fmt.Errorf("encoding tool %q: %w", tool.Name, err)
		}
		tools = append(tools, raw)
	}
	return &mcptunnel.Declaration{Tools: &mcptunnel.DeclaredTools{Tools: tools}}, nil
}

// readEventStream calls fn for each event until fn returns false or the stream
// ends. It is deliberately small: the relay only needs to find a reply.
func readEventStream(r io.Reader, fn func(name string, data []byte) bool) error {
	sc := bufio.NewScanner(r)
	// One event is one reply, so the reply limit bounds a line too.
	sc.Buffer(make([]byte, 0, 64*1024), maxReplyBytes)

	var name string
	var data [][]byte

	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			if name != "" || len(data) > 0 {
				if !fn(name, bytes.Join(data, []byte("\n"))) {
					return nil
				}
				name, data = "", nil
			}
		case strings.HasPrefix(line, ":"):
		default:
			field, value, found := strings.Cut(line, ":")
			if !found {
				field, value = line, ""
			}
			value = strings.TrimPrefix(value, " ")
			switch field {
			case "event":
				name = value
			case "data":
				data = append(data, []byte(value))
			}
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if name != "" || len(data) > 0 {
		fn(name, bytes.Join(data, []byte("\n")))
	}
	return nil
}
