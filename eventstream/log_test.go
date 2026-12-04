package eventstream

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func openTestLog(t *testing.T, opts LogOptions) (*Log, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "events.jsonl")
	log, err := OpenLog(path, opts)
	if err != nil {
		t.Fatalf("open log: %v", err)
	}
	return log, path
}

func TestLogPositionsSurviveReopenAndReplay(t *testing.T) {
	log, path := openTestLog(t, LogOptions{MaxEvents: 10, Sync: true})
	first, err := log.Append("jobs", "created", map[string]any{"id": "one"})
	if err != nil {
		t.Fatalf("append first: %v", err)
	}
	second, err := log.Append("jobs", "created", map[string]any{"id": "two"})
	if err != nil {
		t.Fatalf("append second: %v", err)
	}
	if first.Position != 1 || second.Position != 2 {
		t.Fatalf("unexpected positions: %d %d", first.Position, second.Position)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("close log: %v", err)
	}

	reopened, err := OpenLog(path, LogOptions{MaxEvents: 10, Sync: true})
	if err != nil {
		t.Fatalf("reopen log: %v", err)
	}
	defer reopened.Close()
	if reopened.LastPosition() != 2 {
		t.Fatalf("last position after reopen = %d, want 2", reopened.LastPosition())
	}
	third, err := reopened.Append("jobs", "created", map[string]any{"id": "three"})
	if err != nil {
		t.Fatalf("append after reopen: %v", err)
	}
	if third.Position != 3 {
		t.Fatalf("position after reopen = %d, want 3", third.Position)
	}

	events, err := reopened.ReplayAfter(1, "jobs")
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(events) != 2 || events[0].Position != 2 || events[1].Position != 3 {
		t.Fatalf("replayed events = %#v", events)
	}
}

func TestLogTruncatesOnlyMalformedTail(t *testing.T) {
	log, path := openTestLog(t, LogOptions{MaxEvents: 10, Sync: true})
	if _, err := log.Append("jobs", "one", nil); err != nil {
		t.Fatalf("append first: %v", err)
	}
	if _, err := log.Append("jobs", "two", nil); err != nil {
		t.Fatalf("append second: %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("close log: %v", err)
	}

	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatalf("open tail: %v", err)
	}
	if _, err := file.WriteString(`{"position":3` + "\n"); err != nil {
		t.Fatalf("write bad tail: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close tail: %v", err)
	}

	reopened, err := OpenLog(path, LogOptions{MaxEvents: 10, Sync: true})
	if err != nil {
		t.Fatalf("reopen log: %v", err)
	}
	defer reopened.Close()
	if got := reopened.LastPosition(); got != 2 {
		t.Fatalf("last position = %d, want 2", got)
	}
	if events := reopened.Events(); len(events) != 2 {
		t.Fatalf("events after tail truncation = %d, want 2", len(events))
	}
	event, err := reopened.Append("jobs", "three", nil)
	if err != nil {
		t.Fatalf("append after tail truncation: %v", err)
	}
	if event.Position != 3 {
		t.Fatalf("next position = %d, want 3", event.Position)
	}
}

func TestLogDoesNotTruncateCorruptionBeforeLaterRecord(t *testing.T) {
	log, path := openTestLog(t, LogOptions{MaxEvents: 10, Sync: true})
	if _, err := log.Append("jobs", "one", nil); err != nil {
		t.Fatalf("append first: %v", err)
	}
	if _, err := log.Append("jobs", "two", nil); err != nil {
		t.Fatalf("append second: %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("close log: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	bad := []byte("not-json\n")
	corrupt := append([]byte{}, data[:len(data)/2]...)
	corrupt = append(corrupt, bad...)
	corrupt = append(corrupt, data[len(data)/2:]...)
	if err := os.WriteFile(path, corrupt, 0o600); err != nil {
		t.Fatalf("write corrupt log: %v", err)
	}

	if _, err := OpenLog(path, LogOptions{MaxEvents: 10}); err == nil {
		t.Fatal("expected middle corruption error")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read log after failed open: %v", err)
	}
	if len(after) != len(corrupt) {
		t.Fatalf("open changed corrupt log length: %d -> %d", len(corrupt), len(after))
	}
}

func TestLogRetentionAndCursorWindow(t *testing.T) {
	log, path := openTestLog(t, LogOptions{MaxEvents: 2, Sync: true})
	for i := 0; i < 5; i++ {
		if _, err := log.Append("jobs", "tick", i); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatalf("close log: %v", err)
	}

	reopened, err := OpenLog(path, LogOptions{MaxEvents: 2, Sync: true})
	if err != nil {
		t.Fatalf("reopen log: %v", err)
	}
	defer reopened.Close()

	window := reopened.Window()
	if window.Oldest != 4 || window.Latest != 5 {
		t.Fatalf("window = %+v, want oldest=4 latest=5", window)
	}
	if got := reopened.CursorStatus(2); got != ResetCursorExpired {
		t.Fatalf("cursor 2 status = %q, want expired", got)
	}
	if got := reopened.CursorStatus(3); got != "" {
		t.Fatalf("cursor 3 status = %q, want resumable", got)
	}
	if got := reopened.CursorStatus(6); got != ResetCursorAhead {
		t.Fatalf("cursor 6 status = %q, want ahead", got)
	}

	events, err := reopened.ReplayAfter(3, "jobs")
	if err != nil {
		t.Fatalf("replay from 3: %v", err)
	}
	if len(events) != 2 || events[0].Position != 4 || events[1].Position != 5 {
		t.Fatalf("replay from 3 = %#v", events)
	}

	_, err = reopened.ReplayAfter(2, "jobs")
	var cursorErr *CursorError
	if !errors.As(err, &cursorErr) || cursorErr.Reason != ResetCursorExpired {
		t.Fatalf("replay from 2 error = %v", err)
	}
}

func TestLogFiltersTopicsWithoutChangingPositions(t *testing.T) {
	log, _ := openTestLog(t, LogOptions{MaxEvents: 10})
	defer log.Close()

	first, err := log.Append("alpha", "a", map[string]any{"n": 1})
	if err != nil {
		t.Fatalf("append alpha: %v", err)
	}
	second, err := log.Append("beta", "b", map[string]any{"n": 2})
	if err != nil {
		t.Fatalf("append beta: %v", err)
	}
	third, err := log.Append("alpha", "a", map[string]any{"n": 3})
	if err != nil {
		t.Fatalf("append alpha: %v", err)
	}
	if second.Position != first.Position+1 || third.Position != second.Position+1 {
		t.Fatalf("positions are not global: %d %d %d", first.Position, second.Position, third.Position)
	}

	events, err := log.ReplayAfter(0, "alpha")
	if err != nil {
		t.Fatalf("replay alpha: %v", err)
	}
	if len(events) != 2 || events[0].Position != 1 || events[1].Position != 3 {
		t.Fatalf("alpha replay = %#v", events)
	}

	decoded := map[string]any{}
	if err := json.Unmarshal(events[0].Data, &decoded); err != nil {
		t.Fatalf("decode event data: %v", err)
	}
	if decoded["n"] != float64(1) {
		t.Fatalf("decoded event data = %#v", decoded)
	}
}
