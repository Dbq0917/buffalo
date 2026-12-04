package render

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type sse struct {
	Data any    `json:"data"`
	Type string `json:"type"`
}

func (s *sse) String() string {
	b, _ := json.Marshal(s)
	return fmt.Sprintf("data: %s\n\n", string(b))
}

func (s *sse) Bytes() []byte {
	return []byte(s.String())
}

// Event is a standards-compliant server-sent event.
type Event struct {
	ID      string
	Type    string
	Data    any
	Retry   time.Duration
	ResetID bool
}

// EventSource is designed to work with JavaScript EventSource objects.
// see https://developer.mozilla.org/en-US/docs/Web/API/EventSource for
// more details
type EventSource struct {
	w  http.ResponseWriter
	fl http.Flusher
}

func (es *EventSource) Write(t string, d any) error {
	s := &sse{Type: t, Data: d}
	return es.write(s.Bytes())
}

// WriteEvent writes an Event using the SSE id, event, retry, and data fields.
// ResetID writes an empty id field, which clears the browser's Last-Event-ID.
func (es *EventSource) WriteEvent(event Event) error {
	var b strings.Builder
	if event.Retry > 0 {
		fmt.Fprintf(&b, "retry: %d\n", event.Retry.Milliseconds())
	}
	if event.ResetID {
		b.WriteString("id:\n")
	} else if event.ID != "" {
		fmt.Fprintf(&b, "id: %s\n", sseLine(event.ID))
	}
	if event.Type != "" {
		fmt.Fprintf(&b, "event: %s\n", sseLine(event.Type))
	}

	data, err := json.Marshal(event.Data)
	if err != nil {
		return fmt.Errorf("marshal SSE data: %w", err)
	}
	fmt.Fprintf(&b, "data: %s\n\n", data)
	return es.write([]byte(b.String()))
}

// WriteReset tells the page to discard its local stream state. The empty id
// field also makes the next EventSource reconnect start without a stale ID.
func (es *EventSource) WriteReset(data any) error {
	return es.WriteEvent(Event{ResetID: true, Type: "reset", Data: data})
}

// Comment writes an SSE comment, useful for keep-alives.
func (es *EventSource) Comment(text string) error {
	var b strings.Builder
	for _, line := range strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n") {
		fmt.Fprintf(&b, ": %s\n", sseLine(line))
	}
	b.WriteByte('\n')
	return es.write([]byte(b.String()))
}

func sseLine(value string) string {
	value = strings.ReplaceAll(value, "\r", "")
	value = strings.ReplaceAll(value, "\n", "")
	return value
}

func (es *EventSource) write(p []byte) error {
	_, err := es.w.Write(p)
	if err != nil {
		return err
	}
	es.Flush()
	return nil
}

// Flush messages down the pipe. If messages aren't flushed they
// won't be sent.
func (es *EventSource) Flush() {
	es.fl.Flush()
}

type closeNotifier interface {
	CloseNotify() <-chan bool
}

// CloseNotify return true across the channel when the connection
// in the browser has been severed.
func (es *EventSource) CloseNotify() <-chan bool {
	if cn, ok := es.w.(closeNotifier); ok {
		return cn.CloseNotify()
	}
	return nil
}

// NewEventSource returns a new EventSource instance while ensuring
// that the http.ResponseWriter is able to handle EventSource messages.
// It also makes sure to set the proper response heads.
func NewEventSource(w http.ResponseWriter) (*EventSource, error) {
	es := &EventSource{w: w}
	var ok bool
	es.fl, ok = w.(http.Flusher)
	if !ok {
		return es, fmt.Errorf("streaming is not supported")
	}

	es.w.Header().Set("Content-Type", "text/event-stream")
	es.w.Header().Set("Cache-Control", "no-cache")
	es.w.Header().Set("Connection", "keep-alive")
	es.w.Header().Set("Access-Control-Allow-Origin", "*")
	return es, nil
}
