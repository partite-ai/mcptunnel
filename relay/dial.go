package relay

import (
	"context"
	"io"
	"net/http"
	"os"
	"os/exec"
	"slices"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Dial opens one connection to the MCP server being fronted.
//
// A relay calls it once per connection, so it has to return a fresh transport
// every time: a spawned child cannot be started twice, and two conversations
// cannot share one pair of pipes.
type Dial func(ctx context.Context) (mcp.Transport, error)

// ForwardOption changes how [Forward] reaches an MCP server.
type ForwardOption func(*forwarding)

type forwarding struct {
	endpoint   string
	headers    map[string]string
	httpClient *http.Client
}

// ForwardHeaders sets headers sent on every request to the MCP server. They are
// how an application recognises its relay, so they are set last and nothing else
// can displace them.
func ForwardHeaders(headers map[string]string) ForwardOption {
	return func(f *forwarding) { f.headers = headers }
}

// ForwardHTTPClient sets the client used to reach the MCP server, for a caller
// that needs its own timeout, proxy or transport.
func ForwardHTTPClient(client *http.Client) ForwardOption {
	return func(f *forwarding) { f.httpClient = client }
}

// Forward reaches an MCP server over HTTP.
//
// This is the integration case: the application already serves MCP on a route of
// its own and the relay reaches it over loopback, so nothing new is bound and no
// inbound authentication is owed.
func Forward(endpoint string, opts ...ForwardOption) Dial {
	f := &forwarding{endpoint: endpoint}
	for _, opt := range opts {
		opt(f)
	}

	return func(context.Context) (mcp.Transport, error) {
		client := f.httpClient
		if client == nil {
			client = &http.Client{}
		}
		if len(f.headers) > 0 {
			withHeaders := *client
			withHeaders.Transport = &headerRoundTripper{headers: f.headers, next: client.Transport}
			client = &withHeaders
		}
		return &mcp.StreamableClientTransport{Endpoint: f.endpoint, HTTPClient: client}, nil
	}
}

// SpawnOption changes how [Spawn] starts an MCP server.
type SpawnOption func(*spawning)

type spawning struct {
	command   string
	args      []string
	dir       string
	passed    []string
	fixed     map[string]string
	noBaseEnv bool
	stderr    io.Writer
}

// BaseEnv is what a spawned server is given without anyone asking: the variables
// a program needs to run at all rather than any that say who it is.
//
// A child gets nothing else unless it is named. That way round is deliberate.
// The relay's own environment is where its tunnel token usually lives, and
// holding that token is the whole authority to attach — a child that reads it
// can register as this relay and be handed its tool calls. Listing what to
// withhold means knowing every name and spelling a secret might arrive under,
// including inside a URL or a header; listing what to pass needs only what the
// server actually uses.
var BaseEnv = []string{
	"PATH",
	"HOME",
	"TMPDIR", "TEMP", "TMP",
	"LANG", "LC_ALL",
	// Windows: a process started without these cannot find its own system.
	"SYSTEMROOT", "COMSPEC", "PATHEXT", "USERPROFILE", "APPDATA", "LOCALAPPDATA",
}

// SpawnPassEnv passes these variables through from this process, where they are
// set. Names that are not set are left unset rather than passed empty.
func SpawnPassEnv(names ...string) SpawnOption {
	return func(s *spawning) { s.passed = append(s.passed, names...) }
}

// SpawnEnv gives the child one variable with a fixed value, whatever this
// process has. It wins over [SpawnPassEnv] and [BaseEnv] for the same name.
func SpawnEnv(name, value string) SpawnOption {
	return func(s *spawning) {
		if s.fixed == nil {
			s.fixed = make(map[string]string)
		}
		s.fixed[name] = value
	}
}

// SpawnWithoutBaseEnv withholds [BaseEnv], leaving the child with only what
// [SpawnPassEnv] and [SpawnEnv] give it.
func SpawnWithoutBaseEnv() SpawnOption {
	return func(s *spawning) { s.noBaseEnv = true }
}

// SpawnDir sets the child's working directory.
func SpawnDir(dir string) SpawnOption {
	return func(s *spawning) { s.dir = dir }
}

// SpawnStderr sets where the child's stderr goes. It is discarded by default,
// because an MCP server speaks its protocol on stdout and writes whatever it
// likes on stderr.
func SpawnStderr(w io.Writer) SpawnOption {
	return func(s *spawning) { s.stderr = w }
}

// Spawn starts an MCP server as a child and speaks stdio to it, the way any MCP
// client starts a local server. Nothing is bound at all.
//
// The child is given [BaseEnv] and nothing else it is not named: see there for
// why that way round.
func Spawn(command string, args []string, opts ...SpawnOption) Dial {
	s := &spawning{command: command, args: args}
	for _, opt := range opts {
		opt(s)
	}

	return func(context.Context) (mcp.Transport, error) {
		// The command is not tied to a context: the child lives until the
		// transport is closed, which is what ends an MCP session, and the dial
		// context only bounds the handshake.
		cmd := exec.Command(s.command, s.args...)
		cmd.Dir = s.dir
		cmd.Env = s.environ()
		cmd.Stderr = s.stderr
		return &mcp.CommandTransport{Command: cmd}, nil
	}
}

// environ builds the child's environment.
//
// It never returns nil, because exec reads nil as "inherit everything" and that
// is the one answer this must not give.
func (s *spawning) environ() []string {
	names := make([]string, 0, len(BaseEnv)+len(s.passed))
	if !s.noBaseEnv {
		names = append(names, BaseEnv...)
	}
	names = append(names, s.passed...)

	env := make([]string, 0, len(names)+len(s.fixed))
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		if _, fixed := s.fixed[name]; seen[name] || fixed {
			continue
		}
		seen[name] = true
		if value, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+value)
		}
	}
	for name, value := range s.fixed {
		env = append(env, name+"="+value)
	}
	slices.Sort(env)
	return env
}

// InProcess serves calls from an MCP server running in this process.
//
// A Go application that already builds an [mcp.Server] needs nothing on the
// network: the relay connects to it over a pair of in-memory pipes.
func InProcess(server *mcp.Server) Dial {
	return func(ctx context.Context) (mcp.Transport, error) {
		clientSide, serverSide := mcp.NewInMemoryTransports()
		if _, err := server.Connect(ctx, serverSide, nil); err != nil {
			return nil, err
		}
		return clientSide, nil
	}
}

// headerRoundTripper sets the configured headers on every request.
type headerRoundTripper struct {
	headers map[string]string
	next    http.RoundTripper
}

func (rt *headerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	next := rt.next
	if next == nil {
		next = http.DefaultTransport
	}
	clone := req.Clone(req.Context())
	for name, value := range rt.headers {
		clone.Header.Set(name, value)
	}
	return next.RoundTrip(clone)
}
