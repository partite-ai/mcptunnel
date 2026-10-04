// Package inprocesshttp serves HTTP requests in process, for tests that run in
// a synctest bubble.
package inprocesshttp

import (
	"bytes"
	"io"
	"net/http"
	"sync"
)

// Transport serves requests with a handler in this process. An event stream is
// passed on as the handler writes it; anything else is read in full first. It
// opens no socket, so a client using it runs inside a synctest bubble.
type Transport struct {
	Handler http.Handler
}

// Client returns an HTTP client served by handler.
func Client(handler http.Handler) *http.Client {
	return &http.Client{Transport: Transport{Handler: handler}}
}

func (p Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	reader, writer := io.Pipe()
	w := &pipeResponseWriter{header: http.Header{}, stream: writer, ready: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.Handler.ServeHTTP(w, req)
		w.WriteHeader(http.StatusOK)
		writer.Close()
	}()

	select {
	case <-w.ready:
	case <-req.Context().Done():
		// Nobody will read what the handler writes now.
		reader.CloseWithError(req.Context().Err())
		return nil, req.Context().Err()
	}
	if !w.streaming {
		select {
		case <-done:
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
		return &http.Response{StatusCode: w.status, Header: w.header, Body: io.NopCloser(&w.buffered), Request: req}, nil
	}
	go func() {
		select {
		case <-req.Context().Done():
			reader.CloseWithError(req.Context().Err())
		case <-done:
		}
	}()
	return &http.Response{StatusCode: w.status, Header: w.header, Body: reader, Request: req}, nil
}

type pipeResponseWriter struct {
	header    http.Header
	stream    *io.PipeWriter
	buffered  bytes.Buffer
	streaming bool
	status    int
	once      sync.Once
	ready     chan struct{}
}

func (w *pipeResponseWriter) Header() http.Header { return w.header }

func (w *pipeResponseWriter) WriteHeader(status int) {
	w.once.Do(func() {
		w.status = status
		w.streaming = w.header.Get("Content-Type") == "text/event-stream"
		close(w.ready)
	})
}

func (w *pipeResponseWriter) Write(p []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	if w.streaming {
		return w.stream.Write(p)
	}
	return w.buffered.Write(p)
}

func (w *pipeResponseWriter) Flush() {}
