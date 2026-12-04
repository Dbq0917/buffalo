package render

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestEventSourceWriteEvent(t *testing.T) {
	recorder := httptest.NewRecorder()
	es, err := NewEventSource(recorder)
	if err != nil {
		t.Fatalf("new event source: %v", err)
	}
	if err := es.WriteEvent(Event{
		ID:   "41",
		Type: "update",
		Data: map[string]any{"value": 42},
	}); err != nil {
		t.Fatalf("write event: %v", err)
	}

	body := recorder.Body.String()
	if !strings.HasPrefix(body, "id: 41\nevent: update\ndata: ") {
		t.Fatalf("event body = %q", body)
	}
	if !strings.HasSuffix(body, "\n\n") {
		t.Fatalf("event body is not terminated: %q", body)
	}
	data := strings.TrimSuffix(strings.TrimPrefix(body, "id: 41\nevent: update\ndata: "), "\n\n")
	var decoded map[string]any
	if err := json.Unmarshal([]byte(data), &decoded); err != nil {
		t.Fatalf("decode data: %v", err)
	}
	if decoded["value"] != float64(42) {
		t.Fatalf("decoded data = %#v", decoded)
	}
	if recorder.Flushed != true {
		t.Fatal("event source did not flush")
	}
}

func TestEventSourceWriteResetClearsID(t *testing.T) {
	recorder := httptest.NewRecorder()
	es, err := NewEventSource(recorder)
	if err != nil {
		t.Fatalf("new event source: %v", err)
	}
	if err := es.WriteReset(map[string]any{"reason": "expired"}); err != nil {
		t.Fatalf("write reset: %v", err)
	}
	body := recorder.Body.String()
	if !strings.HasPrefix(body, "id:\nevent: reset\ndata: ") {
		t.Fatalf("reset body = %q", body)
	}
}

func TestEventSourceComment(t *testing.T) {
	recorder := httptest.NewRecorder()
	es, err := NewEventSource(recorder)
	if err != nil {
		t.Fatalf("new event source: %v", err)
	}
	if err := es.Comment("keepalive\nsecond line"); err != nil {
		t.Fatalf("write comment: %v", err)
	}
	body := recorder.Body.String()
	if body != ": keepalive\n: second line\n\n" {
		t.Fatalf("comment body = %q", body)
	}
}
