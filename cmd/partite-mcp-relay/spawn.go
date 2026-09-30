package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/partite-ai/mcptunnel"
)

// spawnTarget launches an MCP server as a child and speaks stdio to it, the way
// every MCP client launches a local server. Nothing is bound at all.
type spawnTarget struct {
	cfg    *SpawnConfig
	logger *slog.Logger

	// onToolsChanged is called when a child reports its tool list changed. The
	// relay re-attaches, which is how a new declaration reaches mesh: a
	// notification says the list moved but not what it moved to, and there is no
	// way for mesh to ask one relay.
	onToolsChanged func()

	// secrets are the relay's own credentials, kept out of the child's
	// environment. The child is often software the relay's operator did not write.
	secrets []string

	children *pool[*child]
}

func newSpawnTarget(cfg *SpawnConfig, secrets []string, logger *slog.Logger) *spawnTarget {
	t := &spawnTarget{cfg: cfg, secrets: secrets, logger: logger, onToolsChanged: func() {}}
	t.children = newPool(cfg.TargetPool, t.startChild, func(c *child) { c.stop() })
	return t
}

func (t *spawnTarget) Describe() string {
	if t.cfg.Stateful {
		return fmt.Sprintf("spawn %s (stateful, %d at once)", t.cfg.Command, t.cfg.Pool)
	}
	return fmt.Sprintf("spawn %s (pool of %d)", t.cfg.Command, t.cfg.Pool)
}

// OnToolsChanged registers what to do when the fronted server reports its tool
// list changed.
func (t *spawnTarget) OnToolsChanged(fn func()) { t.onToolsChanged = fn }

func (t *spawnTarget) startChild() (*child, error) {
	return startChild(t.command(context.WithoutCancel(context.Background())), t.logger, t.onToolsChanged)
}

func (t *spawnTarget) Inventory(ctx context.Context) (*mcptunnel.Declaration, error) {
	// Inventory gets its own short-lived child so it cannot disturb a session's
	// state, and so a server that is only started to be inspected exits again.
	cmd := t.command(ctx)
	return inventoryVia(ctx, &mcp.CommandTransport{Command: cmd})
}

func (t *spawnTarget) command(ctx context.Context) *exec.Cmd {
	cmd := exec.CommandContext(ctx, t.cfg.Command, t.cfg.Args...)
	cmd.Dir = t.cfg.WorkDir
	cmd.Env = childEnviron(t.secrets)
	for name, value := range t.cfg.Env {
		cmd.Env = append(cmd.Env, name+"="+value)
	}
	return cmd
}

// childEnviron is the relay's environment with the relay's own credentials taken
// out.
//
// A spawned server inherits the environment, and the environment is where the
// relay's token usually comes from. Holding that token is the whole authorization
// to attach, so a child that can read it can attach to mesh as this relay and
// receive its tool calls. The child is frequently a server the operator did not
// write, and it needs none of this to serve stdio.
//
// The well-known names go by name, because the relay may have been given its
// credential some other way and the variable can still be sitting there. Anything
// else goes by value, which is what catches a variable the configuration referred
// to as ${SOMETHING_ELSE}.
func childEnviron(secrets []string) []string {
	withheld := map[string]bool{tokenEnv: true}

	values := make(map[string]bool, len(secrets))
	for _, secret := range secrets {
		// A short value is not a credential and could match something ordinary.
		if len(secret) >= 8 {
			values[secret] = true
		}
	}

	environ := os.Environ()
	out := make([]string, 0, len(environ))
	for _, entry := range environ {
		name, value, _ := strings.Cut(entry, "=")
		if withheld[name] || values[value] {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func (t *spawnTarget) Serve(ctx context.Context, env *mcptunnel.Envelope) (*mcptunnel.ResponseEnvelope, error) {
	c, release, err := t.children.acquire(ctx, env.ConversationID)
	if err != nil {
		return nil, err
	}
	defer release()
	return c.serve(ctx, env)
}

func (t *spawnTarget) Close() { t.children.Close() }

// child is one spawned MCP server.
//
// Messages are relayed as bytes over stdio, correlated by JSON-RPC id, so
// everything mesh sends reaches the server as it was sent.
type child struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	logger *slog.Logger

	// onToolsChanged is called when this server says its tool list moved.
	onToolsChanged func()

	writeMu sync.Mutex

	mu      sync.Mutex
	waiters map[string]chan json.RawMessage
	used    time.Time
	stopped bool
	exitErr error
	exited  chan struct{}
}

func startChild(cmd *exec.Cmd, logger *slog.Logger, onToolsChanged func()) (*child, error) {
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("starting %s: %w", cmd.Path, err)
	}

	c := &child{
		cmd:            cmd,
		stdin:          stdin,
		logger:         logger,
		onToolsChanged: onToolsChanged,
		waiters:        make(map[string]chan json.RawMessage),
		used:           time.Now(),
		exited:         make(chan struct{}),
	}

	go c.readLoop(stdout)
	go c.logStderr(stderr)
	go func() {
		c.exitErr = cmd.Wait()
		close(c.exited)
		c.failWaiters()
	}()

	return c, nil
}

func (c *child) touch() {
	c.mu.Lock()
	c.used = time.Now()
	c.mu.Unlock()
}

func (c *child) lastUsed() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.used
}

func (c *child) readLoop(stdout io.Reader) {
	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var probe struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if err := json.Unmarshal(line, &probe); err != nil {
			c.logger.Warn("discarding unparseable output from the server", "error", err)
			continue
		}
		// No id means a notification, which nothing is waiting for. One of them
		// matters: a changed tool list has to reach mesh, and re-attaching is what
		// carries a fresh declaration up.
		if len(probe.ID) == 0 || string(probe.ID) == "null" {
			if probe.Method == notificationToolsListChanged && c.onToolsChanged != nil {
				c.logger.Info("the server reported its tool list changed, re-declaring")
				go c.onToolsChanged()
			}
			continue
		}

		payload := append(json.RawMessage(nil), line...)
		c.mu.Lock()
		w, ok := c.waiters[string(probe.ID)]
		if ok {
			delete(c.waiters, string(probe.ID))
		}
		c.mu.Unlock()
		if ok {
			w <- payload
		}
	}
}

func (c *child) logStderr(stderr io.Reader) {
	sc := bufio.NewScanner(stderr)
	sc.Buffer(make([]byte, 0, 8*1024), 1<<20)
	for sc.Scan() {
		if line := sc.Text(); line != "" {
			c.logger.Info("server stderr", "line", line)
		}
	}
}

func (c *child) failWaiters() {
	c.mu.Lock()
	waiters := c.waiters
	c.waiters = make(map[string]chan json.RawMessage)
	c.mu.Unlock()
	for _, w := range waiters {
		close(w)
	}
}

func (c *child) serve(ctx context.Context, env *mcptunnel.Envelope) (*mcptunnel.ResponseEnvelope, error) {
	c.touch()

	var probe struct {
		ID json.RawMessage `json:"id"`
	}
	if err := json.Unmarshal(env.Request, &probe); err != nil {
		return nil, fmt.Errorf("the message is not JSON: %w", err)
	}
	notification := len(probe.ID) == 0 || string(probe.ID) == "null"

	var reply chan json.RawMessage
	if !notification {
		reply = make(chan json.RawMessage, 1)
		c.mu.Lock()
		c.waiters[string(probe.ID)] = reply
		c.mu.Unlock()
	}

	if err := c.write(env.Request); err != nil {
		if !notification {
			c.mu.Lock()
			delete(c.waiters, string(probe.ID))
			c.mu.Unlock()
		}
		return nil, err
	}
	if notification {
		return nil, nil
	}

	select {
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.waiters, string(probe.ID))
		c.mu.Unlock()
		return nil, ctx.Err()
	case payload, ok := <-reply:
		if !ok {
			return nil, fmt.Errorf("the server exited before replying: %w", c.exitErr)
		}
		return &mcptunnel.ResponseEnvelope{Response: payload}, nil
	}
}

func (c *child) write(message json.RawMessage) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if _, err := c.stdin.Write(append(bytes.TrimSpace(message), '\n')); err != nil {
		return fmt.Errorf("writing to the server: %w", err)
	}
	return nil
}

// stop asks the child to exit, then insists.
func (c *child) stop() {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	c.stopped = true
	c.mu.Unlock()

	// Closing stdin is how a well-behaved stdio server is told to exit.
	_ = c.stdin.Close()

	select {
	case <-c.exited:
		return
	case <-time.After(5 * time.Second):
	}

	if c.cmd.Process != nil {
		_ = c.cmd.Process.Kill()
	}
	<-c.exited
}

var _ Target = (*spawnTarget)(nil)

// notificationToolsListChanged is the MCP notification a server sends when the
// tools it offers have changed.
const notificationToolsListChanged = "notifications/tools/list_changed"
