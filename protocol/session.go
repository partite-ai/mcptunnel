package protocol

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"
)

// session is one registration with mesh: the token to present for everything
// but creating another, and how often mesh will beat on its event stream.
//
// Sessions are compared by pointer rather than by token, so a caller can ask
// for one that is not the session it just found gone.
type session struct {
	token     string
	heartbeat time.Duration
}

// createSession registers this relay and returns the session.
//
// It is safe to call again after a failure: a session whose token never reached
// the relay has nothing holding it open, so mesh discards it.
func (c *Client) createSession(ctx context.Context, declared declaration, previous string) (*session, error) {
	body, err := json.Marshal(&sessionRequest{
		Tools:                declared.tools,
		Capabilities:         declared.capabilities,
		ClientInfo:           c.clientInfo,
		PreviousSessionToken: previous,
	})
	if err != nil {
		return nil, fmt.Errorf("mcptunnel: encoding the session request: %w", err)
	}

	resp, err := c.sendRequest(ctx, http.MethodPost, pathSessions, schemeBearer, c.token, body)
	if err != nil {
		return nil, fmt.Errorf("mcptunnel: registering a session: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, errorFromStatus("registering a session", resp, credentialTunnelKey)
	}

	var created sessionResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxBodyBytes)).Decode(&created); err != nil {
		return nil, fmt.Errorf("mcptunnel: reading the session: %w", err)
	}
	if created.SessionToken == "" {
		return nil, errors.New("mcptunnel: mesh returned no session token")
	}

	heartbeat := time.Duration(created.HeartbeatIntervalMS) * time.Millisecond
	if heartbeat <= 0 {
		heartbeat = 30 * time.Second
	}

	return &session{token: created.SessionToken, heartbeat: heartbeat}, nil
}

// deleteSession ends a session, so mesh stops counting this relay as available
// rather than waiting for it to expire.
func (c *Client) deleteSession(ctx context.Context, live *session) error {
	resp, err := c.sendRequest(ctx, http.MethodDelete, pathSessions, schemeSession, live.token, nil)
	if err != nil {
		return fmt.Errorf("mcptunnel: closing the session: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		if err := errorFromStatus("closing the session", resp, credentialSession); !errors.Is(err, errSessionGone) {
			return err
		}
	}
	drainBody(resp)
	return nil
}
