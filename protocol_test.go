package mcptunnel

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestReadSSE(t *testing.T) {
	stream := strings.Join([]string{
		"event: heartbeat",
		"data: {}",
		"",
		": a comment keep-alive",
		"event: heartbeat",
		"data: {}",
		"",
		"event: terminated",
		"data: {}",
		"",
	}, "\n")

	var names []string
	err := readSSE(strings.NewReader(stream), func(ev sseEvent) error {
		names = append(names, ev.Name)
		return nil
	})
	if err != nil {
		t.Fatalf("readSSE: %v", err)
	}

	want := []string{EventHeartbeat, EventHeartbeat, EventTerminated}
	if len(names) != len(want) {
		t.Fatalf("got events %v, want %v", names, want)
	}
	for i := range want {
		if names[i] != want[i] {
			t.Fatalf("got events %v, want %v", names, want)
		}
	}
}

// A data field spanning several lines is joined with newlines, per the SSE rules.
func TestReadSSEJoinsMultilineData(t *testing.T) {
	stream := "event: heartbeat\ndata: {\ndata: \"at\":\"now\"\ndata: }\n\n"

	var payload struct {
		At string `json:"at"`
	}
	err := readSSE(strings.NewReader(stream), func(ev sseEvent) error {
		return json.Unmarshal(ev.Data, &payload)
	})
	if err != nil {
		t.Fatalf("readSSE: %v", err)
	}
	if payload.At != "now" {
		t.Fatalf("got %q", payload.At)
	}
}

// A stream that ends without a trailing blank line still delivers its last event,
// which is what happens when a connection drops mid-flight.
func TestReadSSEDeliversTrailingEvent(t *testing.T) {
	var seen int
	err := readSSE(strings.NewReader("event: heartbeat\ndata: {}"), func(sseEvent) error {
		seen++
		return nil
	})
	if err != nil {
		t.Fatalf("readSSE: %v", err)
	}
	if seen != 1 {
		t.Fatalf("got %d events, want 1", seen)
	}
}

func TestBackoffStaysWithinBounds(t *testing.T) {
	const minDelay, maxDelay = time.Second, time.Minute
	for attempt := range 20 {
		d := backoff(attempt, minDelay, maxDelay)
		if d < 0 || d > maxDelay {
			t.Fatalf("backoff(%d) = %v, outside [0, %v]", attempt, d, maxDelay)
		}
	}
}

// A relay treats the lease mesh granted as the one it holds, so a renewal is
// computed against what mesh is actually keeping rather than what was asked for.
func TestEnvelopeReportsTheGrantedLease(t *testing.T) {
	if got := (&Envelope{LeaseMS: 5000}).Lease(); got != 5*time.Second {
		t.Fatalf("got %v, want 5s", got)
	}
	// Mesh always states one, but a relay must not divide by zero if it does not.
	if got := (&Envelope{}).Lease(); got != DefaultLease {
		t.Fatalf("got %v, want %v", got, DefaultLease)
	}
}
