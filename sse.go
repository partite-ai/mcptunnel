package mcptunnel

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"strings"
)

// sseEvent is one server-sent event.
type sseEvent struct {
	Name string
	Data []byte
}

// readSSE calls fn for each event on r until the stream ends or fn returns an
// error. Fields other than "event" and "data" are ignored: the tunnel protocol
// uses neither ids nor retry hints.
func readSSE(r io.Reader, fn func(sseEvent) error) error {
	sc := bufio.NewScanner(r)
	// Tool declarations and results can be large, so allow a generous line.
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)

	var name string
	var data [][]byte

	dispatch := func() error {
		if name == "" && len(data) == 0 {
			return nil
		}
		ev := sseEvent{Name: name, Data: bytes.Join(data, []byte("\n"))}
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
		return fmt.Errorf("reading event stream: %w", err)
	}
	// A stream that ends without a blank line still delivers its last event.
	return dispatch()
}
