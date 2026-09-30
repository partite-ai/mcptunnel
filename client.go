package mcptunnel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Handler is what a relay implements to serve a tunnel.
type Handler interface {
	// Declare reports what this relay serves. It is called once per session,
	// including on every reconnect, so a relay whose tools have changed
	// re-declares them by returning the new list.
	Declare(ctx context.Context) (*Declaration, error)

	// HandleSession reports that a session is registered and the relay is
	// serving.
	HandleSession(ctx context.Context)

	// HandleMessage serves one delivered message.
	//
	// It runs on a goroutine of its own and may block for as long as the work
	// takes. The client bounds how many run at once and does not ask mesh for
	// work while that bound is reached, which is the whole of the backpressure:
	// a relay with nowhere to put a message simply does not ask for one.
	HandleMessage(ctx context.Context, env *Envelope)

	// HandleSessionEnded reports that the session ended. The client creates
	// another unless the context is done.
	HandleSessionEnded(ctx context.Context, err error)
}

// Client speaks the tunnel protocol to a mesh.
type Client struct {
	// Redeclare, if set, is handed a function to call when the fronted server's
	// tool list has changed. Calling it replaces the session so the next one
	// carries a fresh declaration. It returns a function that unregisters.
	Redeclare func(func()) func()

	// BaseURL is the mesh to serve. Empty means DefaultBaseURL, which is the
	// Partite cloud endpoint.
	BaseURL string

	// Token is the tunnel key. It is presented once, to create a session, and
	// never again. It resolves to one (connection, subscription) pair, and this
	// relay names neither: nothing in a URL says what to serve.
	Token string

	// ClientInfo names this relay for an operator reading a list of them.
	ClientInfo *ClientInfo

	// Lease is how long mesh holds a delivered message before offering it
	// elsewhere. Zero means DefaultLease.
	Lease time.Duration

	// Wait is how long a poll asks mesh to hold the request open when there is
	// nothing to do. Zero means DefaultWait.
	Wait time.Duration

	// MaxInFlight bounds how many messages are being served at once. The poll
	// loop acquires before it asks for work, so a busy relay stops asking. Zero
	// means one.
	MaxInFlight int

	HTTPClient *http.Client
	Logger     *slog.Logger

	// MinBackoff and MaxBackoff bound the delay before a failed session is
	// created again. Zero values use defaults of one second and one minute.
	MinBackoff time.Duration
	MaxBackoff time.Duration

	// token guards the current session token, which the poll loop and the event
	// stream both read and a replacement writes.
	mu           sync.Mutex
	sessionToken string
}

// ErrUnauthorized reports a tunnel key mesh refused. Creating another session
// will not help until the key is replaced.
var ErrUnauthorized = errors.New("tunnel: unauthorized")

// ErrStopped reports that mesh told this relay to stop. It is not a failure to
// retry: mesh will keep saying the same thing.
var ErrStopped = errors.New("tunnel: mesh told this relay to stop")

// errSessionGone reports a session mesh no longer has. Creating another is the
// normal recovery.
var errSessionGone = errors.New("tunnel: the session is gone")

// errRedeclare ends a session so the next one carries a fresh declaration.
//
// A declaration only travels when a session is created, and mesh has no way to
// ask one relay for its tools — relays are interchangeable, so a queued
// tools/list could be answered by any of them. Replacing the session is how a
// new list gets up.
var errRedeclare = errors.New("tunnel: re-declaring")

// errTerminated reports the terminated event: mesh has ended this session.
var errTerminated = errors.New("tunnel: the session was terminated")

func (c *Client) baseURL() string {
	if c.BaseURL == "" {
		return DefaultBaseURL
	}
	return strings.TrimSuffix(c.BaseURL, "/")
}

// UsingDefaultBaseURL reports whether no mesh URL was configured. A self-hosted
// deployment that forgets to set one will otherwise fail authentication against
// the cloud with no clue why.
func (c *Client) UsingDefaultBaseURL() bool { return c.BaseURL == "" }

func (c *Client) httpClient() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}
	return http.DefaultClient
}

func (c *Client) logger() *slog.Logger {
	if c.Logger != nil {
		return c.Logger
	}
	return slog.Default()
}

func (c *Client) lease() time.Duration {
	if c.Lease > 0 {
		return c.Lease
	}
	return DefaultLease
}

func (c *Client) wait() time.Duration {
	if c.Wait > 0 {
		return c.Wait
	}
	return DefaultWait
}

func (c *Client) maxInFlight() int {
	if c.MaxInFlight > 0 {
		return c.MaxInFlight
	}
	return 1
}

func (c *Client) currentToken() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessionToken
}

func (c *Client) setToken(token string) {
	c.mu.Lock()
	c.sessionToken = token
	c.mu.Unlock()
}

// Run creates a session and serves until ctx is done, replacing the session
// whenever it ends.
//
// A refused key is not retried: it will not start working, and retrying hides
// the cause. Neither is a stop: mesh will keep saying it.
func (c *Client) Run(ctx context.Context, h Handler) error {
	if c.Token == "" {
		return errors.New("tunnel: no token configured")
	}

	minBackoff, maxBackoff := c.MinBackoff, c.MaxBackoff
	if minBackoff <= 0 {
		minBackoff = time.Second
	}
	if maxBackoff <= 0 {
		maxBackoff = time.Minute
	}

	// Work outlives the session it arrived through: a receipt is independent of
	// it, so a relay whose session has ended can still answer. Only shutting the
	// relay down stops work in progress.
	workCtx, stopWork := context.WithCancel(context.WithoutCancel(ctx))
	defer stopWork()
	var working sync.WaitGroup
	defer working.Wait()

	var attempt int
	for {
		err := c.serveSession(ctx, workCtx, &working, h)
		if ctx.Err() != nil {
			c.closeSession(context.WithoutCancel(ctx))
			return ctx.Err()
		}
		if errors.Is(err, ErrUnauthorized) || errors.Is(err, ErrStopped) {
			return err
		}
		h.HandleSessionEnded(ctx, err)

		// Replacing a session on purpose is not a failure, and neither is mesh
		// ending one: creating another immediately is the intended recovery, so
		// neither backs off nor counts against a session that really did fail.
		if errors.Is(err, errRedeclare) || errors.Is(err, errSessionGone) || errors.Is(err, errTerminated) {
			if !errors.Is(err, errRedeclare) {
				// There is no live session left to replace, so the next one
				// should not hand this token up as though there were.
				c.setToken("")
			}
			attempt = 0
			continue
		}

		// Mesh pacing this relay says how long to wait, which is also what keeps
		// a fleet from coming back in lockstep after a restart.
		delay := backoff(attempt, minBackoff, maxBackoff)
		var paced *pacedError
		if errors.As(err, &paced) {
			delay = paced.retryAfter
		}
		attempt++
		c.logger().Warn("tunnel session ended, starting another", "error", err, "delay", delay)

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

// backoff grows exponentially and then jitters, so a mesh restart does not bring
// every relay back in lockstep.
func backoff(attempt int, minDelay, maxDelay time.Duration) time.Duration {
	d := minDelay << min(attempt, 16)
	if d > maxDelay || d <= 0 {
		d = maxDelay
	}
	return d/2 + time.Duration(rand.Int64N(int64(d/2)+1))
}

// serveSession creates one session and polls it until it ends.
func (c *Client) serveSession(ctx, workCtx context.Context, working *sync.WaitGroup, h Handler) error {
	decl, err := h.Declare(ctx)
	if err != nil {
		return fmt.Errorf("inventorying the fronted server: %w", err)
	}
	if decl == nil || decl.Tools == nil {
		return errors.New("tunnel: the fronted server declared no tools")
	}

	heartbeat, err := c.createSession(ctx, decl)
	if err != nil {
		return err
	}
	h.HandleSession(ctx)

	// The stream and the poll loop are one session's lifetime: whichever ends
	// first ends the other, because a relay with neither is not registered.
	sessionCtx, endSession := context.WithCancel(ctx)
	defer endSession()

	// Asking for a fresh declaration ends this session; the next one carries the
	// new list and hands this session's token up so there is no gap.
	var redeclared atomic.Bool
	if c.Redeclare != nil {
		stop := c.Redeclare(func() {
			redeclared.Store(true)
			endSession()
		})
		defer stop()
	}

	// The stream and the poll loop are each other's stopping condition. A stream
	// that ends takes the session with it, which is what makes a terminated
	// event stop this relay taking more work rather than only stop its
	// heartbeats.
	streamErr := make(chan error, 1)
	go func() {
		defer endSession()
		streamErr <- c.readEvents(sessionCtx, heartbeat)
	}()

	pollErr := c.poll(sessionCtx, workCtx, working, h)
	endSession()

	// A deliberate replacement cancels both of them, so what they report is that
	// cancellation rather than anything that went wrong.
	if redeclared.Load() {
		return errRedeclare
	}

	// A stream that said why the session ended is the better explanation of why
	// polling stopped. It is read without waiting: the stream ends on its own
	// once the session is cancelled, and a poll that failed first already knows
	// enough.
	select {
	case streamed := <-streamErr:
		if streamed != nil && !errors.Is(streamed, context.Canceled) {
			return streamed
		}
	default:
	}
	return pollErr
}

// createSession registers this relay's declaration and takes a session token.
//
// It is safe to retry: a session created without its token reaching the relay
// has no stream and nobody polling it, so mesh discards it.
func (c *Client) createSession(ctx context.Context, decl *Declaration) (heartbeat time.Duration, err error) {
	body, err := json.Marshal(&sessionRequest{
		Tools:      decl.Tools,
		ClientInfo: c.ClientInfo,
		// A live session this replaces, if there is one. A relay that has
		// restarted holds nothing and sends nothing.
		PreviousSessionToken: c.currentToken(),
	})
	if err != nil {
		return 0, fmt.Errorf("encoding the session request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL()+PathSessions, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", SchemeBearer+" "+c.Token)

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return 0, fmt.Errorf("creating a session: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// The old session is gone either way once mesh has refused this one, and
		// keeping its token would hand a dead one up on the next attempt.
		c.setToken("")
		return 0, c.statusError("creating a session", resp)
	}

	var created sessionResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&created); err != nil {
		return 0, fmt.Errorf("decoding the session: %w", err)
	}
	if created.SessionToken == "" {
		return 0, errors.New("tunnel: mesh returned no session token")
	}
	c.setToken(created.SessionToken)

	heartbeat = time.Duration(created.HeartbeatIntervalMS) * time.Millisecond
	if heartbeat <= 0 {
		heartbeat = 30 * time.Second
	}
	return heartbeat, nil
}

// closeSession ends the session on a clean shutdown, so mesh stops counting this
// relay as present rather than waiting for the session to expire.
func (c *Client) closeSession(ctx context.Context) {
	token := c.currentToken()
	if token == "" {
		return
	}
	c.setToken("")

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.baseURL()+PathSessions, nil)
	if err != nil {
		return
	}
	req.Header.Set("Authorization", SchemeSession+" "+token)
	resp, err := c.httpClient().Do(req)
	if err != nil {
		c.logger().Debug("could not close the tunnel session", "error", err)
		return
	}
	drain(resp)
}

// readEvents holds the stream that keeps this session registered while the relay
// is too busy to poll, and reports when mesh ends it.
func (c *Client) readEvents(ctx context.Context, heartbeat time.Duration) error {
	token := c.currentToken()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL()+PathEvents, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Authorization", SchemeSession+" "+token)

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return fmt.Errorf("opening the event stream: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return c.statusError("opening the event stream", resp)
	}

	// A heartbeat that does not arrive means the stream is dead at the network
	// level, whatever TCP still believes. Reading is what notices, so the
	// deadline is carried by a watchdog that closes the body.
	beat := make(chan struct{}, 1)
	watchdog, stopWatchdog := context.WithCancel(ctx)
	defer stopWatchdog()
	go func() {
		// Twice the interval, so one late heartbeat is not a dead stream.
		t := time.NewTimer(2 * heartbeat)
		defer t.Stop()
		for {
			select {
			case <-watchdog.Done():
				return
			case <-beat:
				t.Reset(2 * heartbeat)
			case <-t.C:
				resp.Body.Close()
				return
			}
		}
	}()

	var terminated bool
	streamErr := readSSE(resp.Body, func(ev sseEvent) error {
		switch ev.Name {
		case EventHeartbeat:
			select {
			case beat <- struct{}{}:
			default:
			}
		case EventTerminated:
			terminated = true
			return errTerminated
		}
		return nil
	})
	if terminated {
		return errTerminated
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if streamErr != nil {
		return streamErr
	}
	return errors.New("tunnel: the event stream closed")
}

// poll asks for work whenever this relay has somewhere to put it.
//
// There is no backpressure mechanism beyond this, and that is the point of
// polling: a relay asks for work when it has a free worker and does not ask when
// it doesn't. Acquiring before the poll rather than after is what keeps it from
// holding a message it cannot start, whose lease would be running down.
func (c *Client) poll(ctx, workCtx context.Context, working *sync.WaitGroup, h Handler) error {
	inFlight := make(chan struct{}, c.maxInFlight())

	for {
		select {
		case inFlight <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}

		env, err := c.takeWork(ctx)
		if err != nil || env == nil {
			<-inFlight
			if err != nil {
				return err
			}
			continue
		}

		working.Add(1)
		go func() {
			defer working.Done()
			defer func() { <-inFlight }()
			h.HandleMessage(workCtx, env)
		}()
	}
}

// takeWork asks for one message, reporting nil when the wait elapsed with
// nothing to do.
//
// It is safe to retry: work claimed but never delivered returns to the queue
// when its lease expires.
func (c *Client) takeWork(ctx context.Context) (*Envelope, error) {
	token := c.currentToken()
	u := fmt.Sprintf("%s%s?wait_ms=%d&lease_ms=%d",
		c.baseURL(), PathWork, c.wait().Milliseconds(), c.lease().Milliseconds())

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", SchemeSession+" "+token)

	resp, err := c.httpClient().Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("polling for work: %w", err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusNoContent:
		drain(resp)
		return nil, nil
	case http.StatusOK:
	default:
		return nil, c.statusError("polling for work", resp)
	}

	var env Envelope
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxEnvelopeBytes)).Decode(&env); err != nil {
		return nil, fmt.Errorf("decoding a delivered message: %w", err)
	}
	if env.Receipt == "" {
		return nil, errors.New("tunnel: mesh delivered a message with no receipt")
	}
	return &env, nil
}

// maxEnvelopeBytes bounds one delivered message, matching the limit mesh puts on
// what it will accept back.
const maxEnvelopeBytes = 4 << 20

// SendResponse returns a relay's reply, against the receipt the message was
// delivered under.
//
// The receipt is the authorization, so this carries no session token: a session
// that ended while a slow tool was running cannot stop its result being
// delivered. A duplicate answer reports ErrDeliveryOver, which means the same
// thing as success did — stop.
func (c *Client) SendResponse(ctx context.Context, receipt string, env *ResponseEnvelope) error {
	body, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("encoding the response: %w", err)
	}
	return c.byReceipt(ctx, "submitting a response", http.MethodPost, PathResponses, receipt, body)
}

// RenewLease sets how much longer mesh holds a delivery, so a slow tool does not
// have its work offered to another relay while it is still being done.
//
// The new deadline is the moment mesh handles the request plus d: it is set, not
// added to what remained.
func (c *Client) RenewLease(ctx context.Context, receipt string, d time.Duration) error {
	if d <= 0 {
		d = c.lease()
	}
	u := fmt.Sprintf("%s?lease_ms=%d", PathLeases, d.Milliseconds())
	return c.byReceipt(ctx, "renewing a lease", http.MethodPost, u, receipt, nil)
}

// ReleaseLease hands a delivery straight back, so another relay can take it now
// rather than when the lease would have expired. A relay calls this for anything
// still in flight when it shuts down.
func (c *Client) ReleaseLease(ctx context.Context, receipt string) error {
	return c.byReceipt(ctx, "releasing a delivery", http.MethodDelete, PathLeases, receipt, nil)
}

// ErrDeliveryOver reports a receipt mesh is no longer accepting: the delivery
// was answered, released, or handed to another relay when this one's lease
// expired. Stop working on it rather than retrying.
var ErrDeliveryOver = errors.New("tunnel: this delivery is over")

// byReceipt addresses one delivery. The receipt is the credential, so no session
// token is sent.
func (c *Client) byReceipt(ctx context.Context, what, method, path, receipt string, body []byte) error {
	if receipt == "" {
		return errors.New("tunnel: no receipt for this delivery")
	}

	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL()+path, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", SchemeReceipt+" "+receipt)

	resp, err := c.httpClient().Do(req)
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusConflict {
		drain(resp)
		return ErrDeliveryOver
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return c.statusError(what, resp)
	}
	drain(resp)
	return nil
}

// pacedError is mesh asking this relay to back off for a stated interval.
type pacedError struct {
	what       string
	retryAfter time.Duration
}

func (e *pacedError) Error() string {
	return fmt.Sprintf("%s: mesh asked for a pause of %s", e.what, e.retryAfter)
}

func (c *Client) statusError(what string, resp *http.Response) error {
	detail, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	msg := strings.TrimSpace(string(detail))

	switch resp.StatusCode {
	case http.StatusUnauthorized:
		// Creating a session is the only call that presents the tunnel key, so
		// this is the key being refused. Everywhere else it is the session, and
		// creating another is the normal recovery.
		if !strings.HasPrefix(what, "creating a session") {
			return errSessionGone
		}
		if c.UsingDefaultBaseURL() {
			return fmt.Errorf("%w: %s refused the token. No mesh URL was configured, so the default %s was used; a self-hosted mesh needs its URL set",
				ErrUnauthorized, what, DefaultBaseURL)
		}
		return fmt.Errorf("%w: %s refused the token: %s", ErrUnauthorized, what, msg)
	case http.StatusForbidden:
		return fmt.Errorf("%w: %s: %s", ErrStopped, what, msg)
	case http.StatusTooManyRequests:
		return &pacedError{what: what, retryAfter: retryAfter(resp)}
	}

	if msg == "" {
		msg = http.StatusText(resp.StatusCode)
	}
	return fmt.Errorf("%s: mesh returned %d: %s", what, resp.StatusCode, msg)
}

// retryAfter reads how long mesh asked this relay to wait. Only the delta-seconds
// form is read: mesh states an interval, and a date would need a trusted clock on
// both sides to mean the same thing.
func retryAfter(resp *http.Response) time.Duration {
	const fallback = 5 * time.Second

	value := strings.TrimSpace(resp.Header.Get("Retry-After"))
	if value == "" {
		return fallback
	}
	seconds, err := strconv.Atoi(value)
	if err != nil || seconds < 0 {
		return fallback
	}
	// An interval this relay is not allowed to shorten, but one it should not
	// accept without bound either.
	return min(time.Duration(seconds)*time.Second, time.Hour)
}

func drain(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
}
