package protocol

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
)

// sendRequest sends one request and returns the response, which the caller closes.
func (c *Client) sendRequest(ctx context.Context, method, path, scheme, credential string, body []byte) (*http.Response, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", scheme+" "+credential)
	return c.httpClient.Do(req)
}

// drain empties and closes a body so the connection can be reused.
func drainBody(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	resp.Body.Close()
}

// readBodyText reads a short error body, for an error message.
func readBodyText(resp *http.Response) string {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	return strings.TrimSpace(string(raw))
}

// sseEvent is one server-sent event.
type sseEvent struct {
	name string
	data []byte
}

// readSSE calls fn for each event until the stream ends or fn returns an error.
// Fields other than "event" and "data" are ignored: this protocol uses neither
// ids nor retry hints.
func readSSE(r io.Reader, fn func(sseEvent) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 4096), 1<<20)

	var name string
	var data [][]byte

	dispatch := func() error {
		if name == "" && len(data) == 0 {
			return nil
		}
		ev := sseEvent{name: name, data: bytes.Join(data, []byte("\n"))}
		name, data = "", nil
		return fn(ev)
	}

	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			if err := dispatch(); err != nil {
				return err
			}
		case strings.HasPrefix(line, ":"):
			// A comment. Servers use these as keep-alives.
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
	// A stream that ends without a blank line still delivers its last event.
	return dispatch()
}
