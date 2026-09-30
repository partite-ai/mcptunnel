// Command partite-mcp-relay connects an MCP server to a Partite mesh over a
// mcptunnel.
//
// The relay makes outbound connections and pulls queued requests down them, so
// the server it fronts needs no inbound endpoint, no new HTTP connector and no
// inbound authentication. It reaches that server either by forwarding to an MCP
// route the application already serves, or by spawning it over stdio.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/partite-ai/mcptunnel"
)

const version = "0.1.0"

// tokenEnv is where the relay looks for a credential when none is configured, so
// the laptop case needs no file.
const tokenEnv = "PARTITE_RELAY_TOKEN"

const meshURLEnv = "PARTITE_MESH_URL"

func main() {
	if err := run(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(2)
		}
		fmt.Fprintln(os.Stderr, "partite-mcp-relay: "+err.Error())
		os.Exit(1)
	}
}

func run(args []string) error {
	// Subcommands come first so "relay inventory -- cmd" reads naturally.
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		switch args[0] {
		case "run":
			return runServe(args[1:])
		case "inventory":
			return runInventory(args[1:])
		case "check":
			return runCheck(args[1:])
		case "version":
			fmt.Println(version)
			return nil
		case "help":
			usage()
			return nil
		default:
			return fmt.Errorf("unknown command %q; try help", args[0])
		}
	}
	return runServe(args)
}

func usage() {
	fmt.Fprint(os.Stderr, `partite-mcp-relay connects an MCP server to a Partite mesh over a mcptunnel.

Usage:
  partite-mcp-relay [flags] [-- command args...]      serve
  partite-mcp-relay inventory [flags] [-- command...] print the tools that would be declared
  partite-mcp-relay check [flags] [-- command...]     declare once, report, exit
  partite-mcp-relay version

Flags:
  -config PATH     configuration file, for more than one attachment
  -forward URL     forward to an MCP endpoint the application already serves
  -mesh URL        mesh to serve (default: the Partite cloud endpoint)
  -lease DURATION  how long mesh holds a delivered message for this relay
  -pool N          instances to keep, which is also how many it serves at once
  -health ADDR     serve readiness on a loopback address, for a container probe
  -log-level LEVEL debug, info, warn or error

A bare -- means spawn: everything after it is the command to launch and speak
stdio to. The credential comes from `+tokenEnv+` unless a config file sets one.

Examples:
  partite-mcp-relay -- python my_server.py
  partite-mcp-relay -forward http://127.0.0.1:3000/mcp
  partite-mcp-relay -config /etc/partite/relay.yaml
`)
}

// flags are the command line options shared by every subcommand.
type flags struct {
	configPath string
	forwardURL string
	meshURL    string
	lease      time.Duration
	pool       int
	healthAddr string
	logLevel   string
	spawnArgv  []string
}

func parseFlags(name string, args []string) (*flags, error) {
	f := &flags{}

	// Everything after a bare -- is the command to spawn, so it must be taken out
	// before flag parsing sees it.
	for i, a := range args {
		if a == "--" {
			f.spawnArgv = args[i+1:]
			args = args[:i]
			break
		}
	}

	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.Usage = usage
	fs.StringVar(&f.configPath, "config", "", "configuration file")
	fs.StringVar(&f.forwardURL, "forward", "", "MCP endpoint to forward to")
	fs.StringVar(&f.meshURL, "mesh", os.Getenv(meshURLEnv), "mesh to serve")
	fs.DurationVar(&f.lease, "lease", 0, "lease duration")
	fs.IntVar(&f.pool, "pool", 0, "instances of the application to keep, which is also how many messages it serves at once")
	fs.StringVar(&f.healthAddr, "health", "", "loopback address to serve readiness on")
	fs.StringVar(&f.logLevel, "log-level", "info", "debug, info, warn or error")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	return f, nil
}

// configure turns flags into a Config, either by reading a file or by building a
// single attachment from the command line.
func (f *flags) configure() (*Config, error) {
	if f.configPath != "" {
		if f.forwardURL != "" || len(f.spawnArgv) > 0 {
			return nil, errors.New("-config cannot be combined with -forward or a spawn command")
		}
		cfg, err := LoadConfig(f.configPath)
		if err != nil {
			return nil, err
		}
		f.applyOverrides(cfg)
		return cfg, nil
	}

	token := os.Getenv(tokenEnv)
	if token == "" {
		return nil, fmt.Errorf("no credential: set %s, or use -config", tokenEnv)
	}

	a := &Attachment{Credential: token, Pool: f.pool, Lease: f.lease}
	switch {
	case f.forwardURL != "" && len(f.spawnArgv) > 0:
		return nil, errors.New("-forward and a spawn command are alternatives; pick one")
	case f.forwardURL != "":
		a.Forward = &ForwardConfig{URL: f.forwardURL}
	case len(f.spawnArgv) > 0:
		a.Spawn = &SpawnConfig{Command: f.spawnArgv[0], Args: f.spawnArgv[1:]}
	default:
		return nil, errors.New("nothing to serve: pass -forward URL, or -- followed by a command to spawn")
	}

	cfg := &Config{
		Mesh:        MeshConfig{URL: f.meshURL},
		Defaults:    Defaults{Pool: f.pool, Lease: f.lease},
		Attachments: []*Attachment{a},
		Health:      HealthConfig{Address: f.healthAddr},
	}
	if err := cfg.resolve(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// applyOverrides lets a flag win over the file, which is what an operator
// expects when debugging a deployed configuration.
func (f *flags) applyOverrides(cfg *Config) {
	if f.meshURL != "" {
		cfg.Mesh.URL = f.meshURL
	}
	if f.healthAddr != "" {
		cfg.Health.Address = f.healthAddr
	}
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	if err := l.UnmarshalText([]byte(level)); err != nil {
		l = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: l}))
}

// targetPoolOf reports the resolved pool settings of an attachment's target.
func targetPoolOf(a *Attachment) TargetPool {
	if a.Forward != nil {
		return a.Forward.TargetPool
	}
	return a.Spawn.TargetPool
}

func newTarget(cfg *Config, a *Attachment, logger *slog.Logger) Target {
	if a.Forward != nil {
		return newForwardTarget(a.Forward)
	}
	return newSpawnTarget(a.Spawn, cfg.Secrets(), logger)
}

func newClient(cfg *Config, a *Attachment, target Target, logger *slog.Logger) *mcptunnel.Client {
	return &mcptunnel.Client{
		BaseURL:     cfg.Mesh.URL,
		Token:       a.Credential,
		Lease:       a.Lease,
		ClientInfo:  &mcptunnel.ClientInfo{Name: "partite-mcp-relay", Version: version},
		MaxInFlight: targetPoolOf(a).Pool,
		Logger:      logger,
		// No timeout: a poll and the event stream are both meant to be held open,
		// and a deadline on the client would cut them at the same interval.
		HTTPClient: &http.Client{},
		// A declaration only travels when a session is created, so a changed tool
		// list replaces the session and the new one carries the new list.
		Redeclare: func(redeclare func()) func() {
			target.OnToolsChanged(redeclare)
			return func() { target.OnToolsChanged(func() {}) }
		},
	}
}

func runServe(args []string) error {
	f, err := parseFlags("run", args)
	if err != nil {
		return err
	}
	cfg, err := f.configure()
	if err != nil {
		return err
	}
	logger := newLogger(f.logLevel)

	if cfg.Mesh.URL == "" {
		logger.Info("no mesh URL configured, using the Partite cloud endpoint",
			"url", mcptunnel.DefaultBaseURL)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	runners := make([]*runner, 0, len(cfg.Attachments))
	for i, a := range cfg.Attachments {
		attachmentLogger := logger.With("attachment", i+1)
		target := newTarget(cfg, a, attachmentLogger)
		runners = append(runners, newRunner(
			newClient(cfg, a, target, attachmentLogger),
			target,
			attachmentLogger,
		))
	}

	if cfg.Health.Address != "" {
		stopHealth := serveHealth(cfg.Health.Address, runners, logger)
		defer stopHealth()
	}

	// Attachments are independent: one failing or reconnecting must not disturb
	// the others, so a fatal error from one does not cancel the rest.
	var wg sync.WaitGroup
	errs := make([]error, len(runners))
	for i, r := range runners {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
				errs[i] = err
				r.logger.Error("attachment stopped", "error", err)
			}
		}()
	}
	wg.Wait()

	// Hand back anything still leased so another relay takes it immediately
	// rather than after the lease expires. Run has already waited for what was
	// in flight, so this is only what did not finish.
	drainCtx, cancelDrain := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancelDrain()
	for _, r := range runners {
		r.Drain(drainCtx)
	}

	return errors.Join(errs...)
}

func serveHealth(addr string, runners []*runner, logger *slog.Logger) func() {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		for _, r := range runners {
			if !r.Ready() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte("not attached\n"))
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
	})

	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("health listener stopped", "error", err)
		}
	}()
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}
}

// runInventory prints what the relay would declare, without attaching.
//
// This answers "why can mesh not see my tool" without reading mesh's logs: if
// the tool is missing here, the problem is the server, not the wiring.
func runInventory(args []string) error {
	f, err := parseFlags("inventory", args)
	if err != nil {
		return err
	}
	logger := newLogger(f.logLevel)

	target, err := targetForDiagnostics(f, logger)
	if err != nil {
		return err
	}
	defer target.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	decl, err := target.Inventory(ctx)
	if err != nil {
		return err
	}

	out := json.NewEncoder(os.Stdout)
	out.SetIndent("", "  ")
	return out.Encode(decl)
}

// runCheck creates one session, reports what mesh accepted, and exits.
func runCheck(args []string) error {
	f, err := parseFlags("check", args)
	if err != nil {
		return err
	}
	cfg, err := f.configure()
	if err != nil {
		return err
	}
	logger := newLogger(f.logLevel)

	if len(cfg.Attachments) != 1 {
		return fmt.Errorf("check works on one attachment at a time, but %d are configured", len(cfg.Attachments))
	}
	a := cfg.Attachments[0]

	target := newTarget(cfg, a, logger)
	defer target.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	c := newClient(cfg, a, target, logger)
	checker := &checkHandler{target: target, done: make(chan struct{})}

	go func() {
		if err := c.Run(ctx, checker); err != nil {
			checker.fail(err)
		}
	}()

	select {
	case <-ctx.Done():
		if checker.err != nil {
			return checker.err
		}
		return errors.New("timed out before mesh accepted the session")
	case <-checker.done:
		// Mesh reports nothing about what the credential resolved to: the relay
		// sent no identifier and needs none back. That it accepted the session at
		// all is the answer the check was after.
		fmt.Printf("serving\n  mesh:    %s\n  target:  %s\n  tools:   %d\n",
			meshDescription(c), target.Describe(), checker.toolCount)
		return nil
	}
}

func meshDescription(c *mcptunnel.Client) string {
	if c.UsingDefaultBaseURL() {
		return mcptunnel.DefaultBaseURL + " (default)"
	}
	return c.BaseURL
}

// targetForDiagnostics builds a target without needing a credential, since
// inventory never talks to mesh.
func targetForDiagnostics(f *flags, logger *slog.Logger) (Target, error) {
	switch {
	case f.forwardURL != "" && len(f.spawnArgv) > 0:
		return nil, errors.New("-forward and a spawn command are alternatives; pick one")
	case f.forwardURL != "":
		cfg := &ForwardConfig{URL: f.forwardURL}
		return newForwardTarget(cfg), nil
	case len(f.spawnArgv) > 0:
		cfg := &SpawnConfig{Command: f.spawnArgv[0], Args: f.spawnArgv[1:]}
		if err := (&Attachment{Credential: "unused", Spawn: cfg}).resolve(Defaults{}); err != nil {
			return nil, err
		}
		return newSpawnTarget(cfg, nil, logger), nil
	case f.configPath != "":
		cfg, err := LoadConfig(f.configPath)
		if err != nil {
			return nil, err
		}
		if len(cfg.Attachments) != 1 {
			return nil, fmt.Errorf("inventory works on one attachment at a time, but %d are configured", len(cfg.Attachments))
		}
		return newTarget(cfg, cfg.Attachments[0], logger), nil
	default:
		return nil, errors.New("nothing to inspect: pass -forward URL, or -- followed by a command to spawn")
	}
}

// checkHandler creates one session and reports.
type checkHandler struct {
	target    Target
	done      chan struct{}
	closeOnce sync.Once
	toolCount int
	err       error
}

func (h *checkHandler) Declare(ctx context.Context) (*mcptunnel.Declaration, error) {
	decl, err := h.target.Inventory(ctx)
	if err != nil {
		return nil, err
	}
	if decl.Tools != nil {
		h.toolCount = len(decl.Tools.Tools)
	}
	return decl, nil
}

func (h *checkHandler) HandleSession(context.Context) {
	h.closeOnce.Do(func() { close(h.done) })
}

func (h *checkHandler) HandleMessage(context.Context, *mcptunnel.Envelope) {}
func (h *checkHandler) HandleSessionEnded(context.Context, error)          {}
func (h *checkHandler) fail(err error)                                     { h.err = err }

var _ mcptunnel.Handler = (*checkHandler)(nil)
