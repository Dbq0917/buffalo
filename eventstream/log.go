package eventstream

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const DefaultMaxEvents = 4096

// Event is one durable event in the log.
//
// Position is global to the log and never changes once the event is written.
// Reopening the log continues after the greatest valid position on disk.
type Event struct {
	Position  uint64          `json:"position"`
	Topic     string          `json:"topic,omitempty"`
	Type      string          `json:"type,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
}

// Window is the currently retained position range.
type Window struct {
	Oldest uint64
	Latest uint64
}

// LogOptions controls the retained window.
//
// MaxEvents defaults to DefaultMaxEvents. MaxBytes is an additional ceiling;
// zero means no byte ceiling. At least the newest event is always retained.
type LogOptions struct {
	MaxEvents int
	MaxBytes  int64
	Sync      bool
}

type logRecord struct {
	event Event
	line  []byte
}

// Log is an append-only JSONL event log with a bounded retained window.
type Log struct {
	mu               sync.RWMutex
	path             string
	opts             LogOptions
	file             *os.File
	records          []logRecord
	bytes            int64
	diskBytes        int64
	pendingEvictions int
	latest           uint64
	closed           bool
}

// OpenLog opens or creates a log. A malformed tail is truncated back to the
// last complete record. Corruption before a later record is reported instead
// of silently discarding valid history.
func OpenLog(path string, opts LogOptions) (*Log, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("event log path is required")
	}
	if opts.MaxEvents < 0 {
		return nil, errors.New("MaxEvents cannot be negative")
	}
	if opts.MaxBytes < 0 {
		return nil, errors.New("MaxBytes cannot be negative")
	}
	if opts.MaxEvents == 0 {
		opts.MaxEvents = DefaultMaxEvents
	}

	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create event log directory: %w", err)
	}

	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open event log: %w", err)
	}

	data, err := io.ReadAll(file)
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("read event log: %w", err)
	}

	records, truncateAt, needsNewline, err := scanLog(data)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if truncateAt >= 0 {
		if err := file.Truncate(truncateAt); err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("truncate corrupt event log tail: %w", err)
		}
	}
	if needsNewline && len(records) > 0 {
		if _, err := file.Write([]byte("\n")); err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("terminate last event log record: %w", err)
		}
		records[len(records)-1].line = append(records[len(records)-1].line, '\n')
	}

	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("stat event log: %w", err)
	}

	l := &Log{
		path:      path,
		opts:      opts,
		file:      file,
		records:   records,
		diskBytes: info.Size(),
	}
	for _, record := range records {
		l.bytes += int64(len(record.line))
		l.latest = record.event.Position
	}

	if opts.Sync {
		if err := l.file.Sync(); err != nil {
			_ = l.file.Close()
			return nil, fmt.Errorf("sync event log: %w", err)
		}
	}

	if evicted := l.trimRetentionLocked(); evicted > 0 {
		if err := l.rewriteLocked(); err != nil {
			if l.file != nil {
				_ = l.file.Close()
			}
			return nil, err
		}
	}

	if _, err := l.file.Seek(0, io.SeekEnd); err != nil {
		_ = l.file.Close()
		return nil, fmt.Errorf("seek event log: %w", err)
	}
	return l, nil
}

// NewLog is an alias for OpenLog.
func NewLog(path string, opts LogOptions) (*Log, error) {
	return OpenLog(path, opts)
}

func scanLog(data []byte) ([]logRecord, int64, bool, error) {
	var records []logRecord
	var previous uint64
	start := 0
	lastWithoutNewline := false

	for start < len(data) {
		newline := bytes.IndexByte(data[start:], '\n')
		end := len(data)
		lineEnd := len(data)
		hasNewline := false
		if newline >= 0 {
			end = start + newline + 1
			lineEnd = start + newline
			hasNewline = true
		}
		lastWithoutNewline = !hasNewline

		line := data[start:lineEnd]
		if len(bytes.TrimSpace(line)) == 0 {
			if hasNewline {
				start = end
				continue
			}
			// Trailing whitespace with no record terminator is a bad tail.
			return records, int64(start), false, nil
		}

		var event Event
		if err := json.Unmarshal(line, &event); err != nil || event.Position == 0 {
			if hasLaterRecord(data[end:]) {
				return nil, -1, false, fmt.Errorf("corrupt event log record at byte %d: %v", start, err)
			}
			return records, int64(start), false, nil
		}
		if event.Position <= previous {
			if hasLaterRecord(data[end:]) {
				return nil, -1, false, fmt.Errorf("non-increasing event position at byte %d: %d", start, event.Position)
			}
			return records, int64(start), false, nil
		}

		lineCopy := make([]byte, len(line))
		copy(lineCopy, line)
		records = append(records, logRecord{event: event, line: lineCopy})
		previous = event.Position
		start = end
	}

	return records, -1, lastWithoutNewline, nil
}

func hasLaterRecord(rest []byte) bool {
	return len(bytes.TrimSpace(rest)) > 0
}

// Append stores a new event and returns it with its durable position.
func (l *Log) Append(topic, eventType string, data any) (Event, error) {
	var raw json.RawMessage
	if data != nil {
		encoded, err := json.Marshal(data)
		if err != nil {
			return Event{}, fmt.Errorf("marshal event data: %w", err)
		}
		raw = encoded
	}
	return l.AppendRaw(topic, eventType, raw)
}

// AppendRaw stores an event whose data is already JSON encoded.
func (l *Log) AppendRaw(topic, eventType string, data json.RawMessage) (Event, error) {
	if len(data) > 0 && !json.Valid(data) {
		return Event{}, errors.New("event data is not valid JSON")
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return Event{}, errors.New("event log is closed")
	}
	if l.file == nil {
		return Event{}, errors.New("event log file is unavailable")
	}

	event := Event{
		Position:  l.latest + 1,
		Topic:     topic,
		Type:      eventType,
		Data:      append(json.RawMessage(nil), data...),
		CreatedAt: time.Now().UTC(),
	}
	line, err := json.Marshal(event)
	if err != nil {
		return Event{}, fmt.Errorf("marshal event: %w", err)
	}
	line = append(line, '\n')

	oldSize := l.diskBytes
	written, err := l.file.Write(line)
	if err != nil {
		_ = l.file.Truncate(oldSize)
		_, _ = l.file.Seek(oldSize, io.SeekStart)
		return Event{}, fmt.Errorf("append event: %w", err)
	}
	if written != len(line) {
		_ = l.file.Truncate(oldSize)
		_, _ = l.file.Seek(oldSize, io.SeekStart)
		return Event{}, fmt.Errorf("append event: short write (%d of %d bytes)", written, len(line))
	}
	l.diskBytes += int64(len(line))
	l.latest = event.Position
	l.bytes += int64(len(line))
	l.records = append(l.records, logRecord{event: event, line: line})
	evicted := l.trimRetentionLocked()
	l.pendingEvictions += evicted
	if l.opts.Sync {
		if err := l.file.Sync(); err != nil {
			return event, fmt.Errorf("sync event: %w", err)
		}
	}
	if evicted > 0 && l.shouldCompactLocked() {
		if err := l.rewriteLocked(); err != nil {
			return event, err
		}
	}
	return event, nil
}

func (l *Log) trimRetentionLocked() int {
	evicted := 0
	for len(l.records) > 1 && len(l.records) > l.opts.MaxEvents {
		l.evictOldestLocked()
		evicted++
	}
	for len(l.records) > 1 && l.opts.MaxBytes > 0 && l.bytes > l.opts.MaxBytes {
		l.evictOldestLocked()
		evicted++
	}
	return evicted
}

func (l *Log) shouldCompactLocked() bool {
	if l.pendingEvictions <= 0 {
		return false
	}
	batch := l.opts.MaxEvents / 8
	if batch < 1 {
		batch = 1
	}
	if l.pendingEvictions >= batch {
		return true
	}
	return l.opts.MaxBytes > 0 && l.diskBytes > l.opts.MaxBytes*2
}

func (l *Log) evictOldestLocked() {
	l.bytes -= int64(len(l.records[0].line))
	l.records = l.records[1:]
}

func (l *Log) rewriteLocked() error {
	dir := filepath.Dir(l.path)
	tmp, err := os.CreateTemp(dir, ".eventstream-*")
	if err != nil {
		return fmt.Errorf("create compacted event log: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	for _, record := range l.records {
		if _, err := tmp.Write(record.line); err != nil {
			_ = tmp.Close()
			return fmt.Errorf("write compacted event log: %w", err)
		}
	}
	if l.opts.Sync {
		if err := tmp.Sync(); err != nil {
			_ = tmp.Close()
			return fmt.Errorf("sync compacted event log: %w", err)
		}
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close compacted event log: %w", err)
	}

	old := l.file
	if err := old.Close(); err != nil {
		l.file = nil
		return fmt.Errorf("close event log before compaction: %w", err)
	}
	l.file = nil
	if err := os.Rename(tmpName, l.path); err != nil {
		l.file, _ = os.OpenFile(l.path, os.O_RDWR|os.O_APPEND, 0o600)
		return fmt.Errorf("replace compacted event log: %w", err)
	}

	l.file, err = os.OpenFile(l.path, os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("reopen compacted event log: %w", err)
	}
	l.diskBytes = l.bytes
	l.pendingEvictions = 0
	return nil
}

// Window returns the oldest and newest positions currently retained.
func (l *Log) Window() Window {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if len(l.records) == 0 {
		return Window{}
	}
	return Window{
		Oldest: l.records[0].event.Position,
		Latest: l.records[len(l.records)-1].event.Position,
	}
}

// LastPosition returns the newest position assigned by this log.
func (l *Log) LastPosition() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.latest
}

// CursorStatus reports whether a position can be resumed from.
func (l *Log) CursorStatus(position uint64) ResetReason {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.cursorStatusLocked(position)
}

func (l *Log) cursorStatusLocked(position uint64) ResetReason {
	if len(l.records) == 0 {
		if position == 0 {
			return ""
		}
		return ResetCursorAhead
	}
	oldest := l.records[0].event.Position
	latest := l.records[len(l.records)-1].event.Position
	if position > latest {
		return ResetCursorAhead
	}
	if oldest > 1 && position < oldest-1 {
		return ResetCursorExpired
	}
	return ""
}

// ReplayAfter returns retained events after position. A "*" or empty topic
// matches every topic.
func (l *Log) ReplayAfter(position uint64, topic string) ([]Event, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	window := l.windowLocked()
	if reason := l.cursorStatusLocked(position); reason != "" {
		return nil, &CursorError{
			Reason: reason,
			Cursor: position,
			Oldest: window.Oldest,
			Latest: window.Latest,
		}
	}

	events := make([]Event, 0, len(l.records))
	for _, record := range l.records {
		if record.event.Position <= position {
			continue
		}
		if topic != "" && topic != "*" && record.event.Topic != topic {
			continue
		}
		events = append(events, copyEvent(record.event))
	}
	return events, nil
}

func (l *Log) windowLocked() Window {
	if len(l.records) == 0 {
		return Window{}
	}
	return Window{
		Oldest: l.records[0].event.Position,
		Latest: l.records[len(l.records)-1].event.Position,
	}
}

func copyEvent(event Event) Event {
	event.Data = append(json.RawMessage(nil), event.Data...)
	return event
}

// Events returns a copy of the retained events.
func (l *Log) Events() []Event {
	l.mu.RLock()
	defer l.mu.RUnlock()
	events := make([]Event, len(l.records))
	for i, record := range l.records {
		events[i] = copyEvent(record.event)
	}
	return events
}

// Close flushes and closes the underlying file.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	if l.file == nil {
		return nil
	}
	if l.opts.Sync {
		if err := l.file.Sync(); err != nil {
			_ = l.file.Close()
			return err
		}
	}
	return l.file.Close()
}

// ParsePosition parses a Last-Event-ID value.
func ParsePosition(value string) (uint64, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, ErrInvalidCursor
	}
	position, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %q", ErrInvalidCursor, value)
	}
	return position, nil
}
