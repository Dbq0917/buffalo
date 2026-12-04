package eventstream

import (
	"bufio"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestHandlerReplaysLastEventID(t *testing.T) {
	log, _ := openTestLog(t, LogOptions{MaxEvents: 10})
	hub := NewHub(log, HubOptions{BufferSize: 8})
	t.Cleanup(func() {
		hub.Close()
		_ = log.Close()
	})
	if _, err := hub.Publish("jobs", "created", map[string]any{"id": 1}); err != nil {
		t.Fatalf("publish first: %v", err)
	}
	if _, err := hub.Publish("jobs", "created", map[string]any{"id": 2}); err != nil {
		t.Fatalf("publish second: %v", err)
	}
	if _, err := hub.Publish("jobs", "created", map[string]any{"id": 3}); err != nil {
		t.Fatalf("publish third: %v", err)
	}

	server := httptest.NewServer(hub.Handler(HandlerOptions{KeepAlive: -1}))
	defer server.Close()

	req, err := http.NewRequest(http.MethodGet, server.URL+"/events?session=s&tab=t&topic=jobs", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Last-Event-ID", "1")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request stream: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", response.StatusCode)
	}
	if contentType := response.Header.Get("Content-Type"); !strings.HasPrefix(contentType, "text/event-stream") {
		t.Fatalf("content type = %q", contentType)
	}

	reader := bufio.NewReader(response.Body)
	first := readSSEFrame(t, reader)
	if first["id"] != "2" || first["event"] != "created" {
		t.Fatalf("first frame = %#v", first)
	}
	second := readSSEFrame(t, reader)
	if second["id"] != "3" {
		t.Fatalf("second frame = %#v", second)
	}
}

func TestHandlerExpiredCursorWritesResetAndClearsID(t *testing.T) {
	log, _ := openTestLog(t, LogOptions{MaxEvents: 2})
	hub := NewHub(log, HubOptions{BufferSize: 4})
	t.Cleanup(func() {
		hub.Close()
		_ = log.Close()
	})
	for i := 0; i < 4; i++ {
		if _, err := hub.Publish("jobs", "tick", i); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}

	server := httptest.NewServer(hub.Handler(HandlerOptions{KeepAlive: -1}))
	defer server.Close()

	req, err := http.NewRequest(http.MethodGet, server.URL+"/events?session=s&tab=t&topic=jobs", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Last-Event-ID", "1")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request reset: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", response.StatusCode)
	}

	frame := readSSEFrame(t, bufio.NewReader(response.Body))
	if frame["event"] != "reset" {
		t.Fatalf("frame event = %q, want reset: %#v", frame["event"], frame)
	}
	if frame["id"] != "" {
		t.Fatalf("reset frame id = %q, want empty", frame["id"])
	}
	var reset Reset
	if err := json.Unmarshal([]byte(frame["data"]), &reset); err != nil {
		t.Fatalf("decode reset: %v", err)
	}
	if reset.Reason != ResetCursorExpired || reset.Oldest != 3 || reset.Latest != 4 {
		t.Fatalf("reset = %+v", reset)
	}
}

func TestHandlerRequiresSessionAndTab(t *testing.T) {
	log, _ := openTestLog(t, LogOptions{MaxEvents: 4})
	hub := NewHub(log, HubOptions{BufferSize: 2})
	t.Cleanup(func() {
		hub.Close()
		_ = log.Close()
	})

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/events?session=s", nil)
	hub.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", recorder.Code)
	}
}

func TestHandlerReplaysEventsPersistedBeforeRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	first, err := OpenLog(path, LogOptions{MaxEvents: 10, Sync: true})
	if err != nil {
		t.Fatalf("open first log: %v", err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := first.Append("jobs", "created", map[string]any{"id": i}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close first log: %v", err)
	}

	reopened, err := OpenLog(path, LogOptions{MaxEvents: 10, Sync: true})
	if err != nil {
		t.Fatalf("reopen log: %v", err)
	}
	hub := NewHub(reopened, HubOptions{BufferSize: 4})
	t.Cleanup(func() {
		hub.Close()
		_ = reopened.Close()
	})
	server := httptest.NewServer(hub.Handler(HandlerOptions{KeepAlive: -1}))
	defer server.Close()

	req, err := http.NewRequest(http.MethodGet, server.URL+"/events?session=s&tab=t&topic=jobs", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Last-Event-ID", "1")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request stream: %v", err)
	}
	defer response.Body.Close()

	reader := bufio.NewReader(response.Body)
	if frame := readSSEFrame(t, reader); frame["id"] != "2" {
		t.Fatalf("first frame after restart = %#v", frame)
	}
	if frame := readSSEFrame(t, reader); frame["id"] != "3" {
		t.Fatalf("second frame after restart = %#v", frame)
	}
}

func readSSEFrame(t *testing.T, reader *bufio.Reader) map[string]string {
	t.Helper()
	frame := map[string]string{}
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read SSE frame: %v", err)
		}
		line = strings.TrimSuffix(line, "\n")
		line = strings.TrimSuffix(line, "\r")
		if line == "" {
			return frame
		}
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			t.Fatalf("invalid SSE line %q", line)
		}
		frame[key] = strings.TrimPrefix(value, " ")
	}
}

func TestHandlerKeepAliveIsAComment(t *testing.T) {
	log, _ := openTestLog(t, LogOptions{MaxEvents: 4})
	hub := NewHub(log, HubOptions{BufferSize: 2})
	t.Cleanup(func() {
		hub.Close()
		_ = log.Close()
	})

	server := httptest.NewServer(hub.Handler(HandlerOptions{KeepAlive: 10 * time.Millisecond}))
	defer server.Close()

	response, err := http.Get(server.URL + "/events?session=s&tab=t&topic=jobs")
	if err != nil {
		t.Fatalf("request stream: %v", err)
	}
	defer response.Body.Close()
	line, err := bufio.NewReader(response.Body).ReadString('\n')
	if err != nil {
		t.Fatalf("read keepalive: %v", err)
	}
	if !strings.HasPrefix(line, ": keepalive") {
		t.Fatalf("keepalive line = %q", line)
	}
}
