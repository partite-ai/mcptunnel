package main

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/partite-ai/mcp-lite/client"
	"github.com/partite-ai/mcptunnel/protocol"
	"github.com/partite-ai/mcptunnel/relay"
)

// drainTimeout is how long handing work back to mesh may take once a relay has
// stopped. Nothing is being served by then; this is the round trip that saves
// another relay waiting out a lease.
const drainTimeout = 30 * time.Second

// attachment is one credential and the MCP server it fronts.
type attachment struct {
	tunnel *protocol.Client
	relay  *relay.Relay
	logger *slog.Logger

	// closeChild stops anything the target left running once the relay has.
	closeChild func()
}

// newAttachment builds one attachment from its configuration.
func newAttachment(meshURL string, a *Attachment, logger *slog.Logger) *attachment {
	tunnel := protocol.NewClient(meshURL, a.Credential,
		protocol.WithClientInfo("partite-mcp-relay", version))

	dial, closeChild := dialFor(a, logger)
	pool := targetPoolOf(a)

	opts := []relay.Option{
		relay.WithWorkers(pool.Pool),
		relay.WithIdleTimeout(pool.IdleTimeout),
		relay.WithClientInfo("partite-mcp-relay", version),
		relay.WithLogger(logger),
	}
	if pool.Stateful {
		opts = append(opts, relay.WithStateful())
	}
	if pool.CallTimeout != 0 {
		opts = append(opts, relay.WithCallTimeout(pool.CallTimeout))
	}

	return &attachment{
		tunnel:     tunnel,
		relay:      relay.New(tunnel, dial, opts...),
		logger:     logger,
		closeChild: closeChild,
	}
}

// Run serves until ctx is done or mesh refuses this relay, then hands back
// anything still held.
func (a *attachment) Run(ctx context.Context) error {
	defer a.closeChild()

	err := a.relay.Run(ctx)

	// The relay never closes what it did not open. Closing releases the work it
	// could not finish and ends the session, so mesh stops offering this relay
	// calls rather than waiting for the session to lapse.
	drainCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), drainTimeout)
	defer cancel()
	if closeErr := a.tunnel.Close(drainCtx); closeErr != nil {
		a.logger.Warn("handing work back to mesh failed", "error", closeErr)
	}
	return err
}

// Ready reports whether mesh currently holds a session for this attachment,
// which is what a container probe is asking.
func (a *attachment) Ready() bool { return a.tunnel.Registered() }

// dialFor builds the dial for an attachment's target, and whatever closing that
// target needs.
func dialFor(a *Attachment, logger *slog.Logger) (relay.Dial, func()) {
	if a.Forward != nil {
		var opts []relay.ForwardOption
		if len(a.Forward.Headers) > 0 {
			opts = append(opts, relay.ForwardHeaders(a.Forward.Headers))
		}
		return relay.Forward(a.Forward.URL, opts...), func() {}
	}

	stderr := newChildLog(logger)
	opts := []relay.SpawnOption{
		relay.SpawnDir(a.Spawn.WorkDir),
		relay.SpawnStderr(stderr),
	}
	if len(a.Spawn.PassEnv) > 0 {
		opts = append(opts, relay.SpawnPassEnv(a.Spawn.PassEnv...))
	}
	for name, value := range a.Spawn.Env {
		opts = append(opts, relay.SpawnEnv(name, value))
	}
	return relay.Spawn(a.Spawn.Command, a.Spawn.Args, opts...), stderr.Close
}

// describeTarget says what an attachment fronts, for an operator reading output
// rather than for anything that routes.
func describeTarget(a *Attachment) string {
	pool := targetPoolOf(a)
	what := "spawn " + a.Spawn.Command
	if a.Forward != nil {
		what = "forward to " + a.Forward.URL
	}
	if pool.Stateful {
		return what + " (stateful)"
	}
	return what + " (" + plural(pool.Pool, "worker") + ")"
}

// targetPoolOf reports the resolved pool settings of an attachment's target.
func targetPoolOf(a *Attachment) TargetPool {
	if a.Forward != nil {
		return a.Forward.TargetPool
	}
	return a.Spawn.TargetPool
}

// toolsOf lists what a target serves, and the capabilities it declares, without
// a credential and without mesh.
//
// This is what the inventory subcommand is: connecting an MCP client and asking
// is the whole of it, and doing it here rather than in the relay package keeps a
// diagnostic out of the code that serves calls.
func toolsOf(ctx context.Context, dial relay.Dial) ([]*mcp.Tool, *mcp.ServerCapabilities, error) {
	transport, err := dial(ctx)
	if err != nil {
		return nil, nil, err
	}

	session, err := client.Connect(ctx, transport, &client.Options{
		ClientInfo: &mcp.Implementation{Name: "partite-mcp-relay", Version: version},
	})
	if err != nil {
		return nil, nil, err
	}
	defer session.Close()

	var tools []*mcp.Tool
	for tool, err := range session.Tools(ctx, nil) {
		if err != nil {
			return nil, nil, err
		}
		tools = append(tools, tool)
	}
	var capabilities *mcp.ServerCapabilities
	if result := session.InitializeResult(); result != nil {
		capabilities = result.Capabilities
	}
	return tools, capabilities, nil
}

// childLog turns a spawned server's stderr into log lines.
//
// A server writes whatever it likes there, and losing it makes a child that will
// not start very hard to diagnose, so it is logged rather than discarded.
type childLog struct {
	logger *slog.Logger
	writer *io.PipeWriter
	done   chan struct{}
	once   sync.Once
}

func newChildLog(logger *slog.Logger) *childLog {
	reader, writer := io.Pipe()
	c := &childLog{logger: logger, writer: writer, done: make(chan struct{})}

	go func() {
		defer close(c.done)
		scanner := bufio.NewScanner(reader)
		scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
		for scanner.Scan() {
			if line := scanner.Text(); line != "" {
				logger.Info("from the MCP server", "stderr", line)
			}
		}
	}()
	return c
}

func (c *childLog) Write(p []byte) (int, error) { return c.writer.Write(p) }

func (c *childLog) Close() {
	c.once.Do(func() {
		_ = c.writer.CloseWithError(io.EOF)
		<-c.done
	})
}
