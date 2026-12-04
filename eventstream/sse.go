package eventstream

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type streamEvent struct {
	ID      string
	Type    string
	Data    any
	Retry   time.Duration
	ResetID bool
}

type streamWriter struct {
	w            http.ResponseWriter
	fl           http.Flusher
	controller   *http.ResponseController
	writeTimeout time.Duration
}

func newStreamWriter(w http.ResponseWriter, writeTimeout time.Duration) (*streamWriter, error) {
	fl, ok := w.(http.Flusher)
	if !ok {
		return nil, fmt.Errorf("streaming is not supported")
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	return &streamWriter{
		w:            w,
		fl:           fl,
		controller:   http.NewResponseController(w),
		writeTimeout: writeTimeout,
	}, nil
}

func (s *streamWriter) Flush() {
	s.setWriteDeadline()
	s.fl.Flush()
}

func (s *streamWriter) WriteEvent(event streamEvent) error {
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
	s.setWriteDeadline()
	_, err = s.w.Write([]byte(b.String()))
	if err != nil {
		return err
	}
	s.Flush()
	return nil
}

func (s *streamWriter) WriteReset(data any) error {
	return s.WriteEvent(streamEvent{ResetID: true, Type: "reset", Data: data})
}

func (s *streamWriter) Comment(text string) error {
	var b strings.Builder
	for _, line := range strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n") {
		fmt.Fprintf(&b, ": %s\n", sseLine(line))
	}
	b.WriteByte('\n')
	s.setWriteDeadline()
	_, err := s.w.Write([]byte(b.String()))
	if err != nil {
		return err
	}
	s.Flush()
	return nil
}

func (s *streamWriter) setWriteDeadline() {
	if s.writeTimeout > 0 {
		_ = s.controller.SetWriteDeadline(time.Now().Add(s.writeTimeout))
	}
}

func sseLine(value string) string {
	value = strings.ReplaceAll(value, "\r", "")
	value = strings.ReplaceAll(value, "\n", "")
	return value
}
