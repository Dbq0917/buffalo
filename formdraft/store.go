package formdraft

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const defaultCompactAfter = 1024

// Options controls durability and cleanup.
//
// Sync forces every successful write to disk before it returns. CompactAfter
// is the number of appended records that triggers an automatic rewrite;
// zero uses the default and a negative value disables automatic compaction.
type Options struct {
	Sync         bool
	CompactAfter int
	Now          func() time.Time
}

type storeState struct {
	drafts    map[string]Draft
	revisions map[string]uint64
	keys      map[string]Key
	records   int
}

func newStoreState() *storeState {
	return &storeState{
		drafts:    map[string]Draft{},
		revisions: map[string]uint64{},
		keys:      map[string]Key{},
	}
}

// Store is a durable collection of form drafts.
type Store struct {
	mu        sync.RWMutex
	path      string
	opts      Options
	file      *os.File
	size      int64
	drafts    map[string]Draft
	revisions map[string]uint64
	keys      map[string]Key
	records   int
	closed    bool
}

// Open opens or creates a draft store. A malformed or incomplete record is
// ignored and removed during startup recovery.
func Open(path string, opts Options) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("form draft store path is required")
	}
	if opts.CompactAfter == 0 {
		opts.CompactAfter = defaultCompactAfter
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create form draft directory: %w", err)
	}

	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open form draft store: %w", err)
	}
	data, err := io.ReadAll(file)
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("read form draft store: %w", err)
	}

	state, complete := scanRecords(data)
	store := &Store{
		path:      path,
		opts:      opts,
		file:      file,
		drafts:    state.drafts,
		revisions: state.revisions,
		keys:      state.keys,
		records:   state.records,
	}
	if !complete {
		if err := store.compactLocked(); err != nil {
			if store.file != nil {
				_ = store.file.Close()
			}
			return nil, err
		}
	} else {
		if err := store.seekEndLocked(); err != nil {
			_ = store.file.Close()
			return nil, err
		}
	}
	return store, nil
}

// OpenStore is an explicit alias for Open.
func OpenStore(path string, opts Options) (*Store, error) {
	return Open(path, opts)
}

// Load returns the latest draft for key when it was captured with schema.
//
// If the stored schema differs, Load returns ErrSchemaMismatch. The returned
// draft carries the current revision but no values, so the caller can replace
// the incompatible snapshot without reading stale fields.
func (s *Store) Load(key Key, schema Schema) (Draft, error) {
	if err := key.Validate(); err != nil {
		return Draft{}, err
	}
	normalized, err := normalizeSchema(schema)
	if err != nil {
		return Draft{}, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return Draft{}, ErrStoreClosed
	}

	draft, ok := s.drafts[key.canonical()]
	if !ok {
		return Draft{}, ErrNotFound
	}
	if schemaSignature(draft.Schema) != schemaSignature(normalized) {
		incompatible := draft.clone()
		incompatible.Values = nil
		return incompatible, ErrSchemaMismatch
	}
	return draft.clone(), nil
}

// Save stores values when expectedRevision matches the current revision.
// A new key starts at revision zero. The returned draft has the next
// revision and an independent copy of the values.
func (s *Store) Save(key Key, schema Schema, values Values, expectedRevision uint64) (Draft, error) {
	if err := key.Validate(); err != nil {
		return Draft{}, err
	}
	normalized, err := normalizeSchema(schema)
	if err != nil {
		return Draft{}, err
	}
	if err := validateValues(normalized, values); err != nil {
		return Draft{}, err
	}
	values = cloneValues(values)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Draft{}, ErrStoreClosed
	}

	ck := key.canonical()
	current := s.revisions[ck]
	if expectedRevision != current {
		return Draft{}, fmt.Errorf("%w: expected revision %d, current revision %d", ErrConflict, expectedRevision, current)
	}
	if current == math.MaxUint64 {
		return Draft{}, ErrRevisionExhausted
	}

	now := s.opts.Now().UTC()
	draft := Draft{
		Key:       key,
		Schema:    normalized,
		Values:    values,
		Revision:  current + 1,
		UpdatedAt: now,
	}
	rec := record{
		Operation: operationSave,
		Key:       key,
		Schema:    normalized,
		Values:    values,
		Revision:  draft.Revision,
		UpdatedAt: now,
	}
	if err := s.appendLocked(rec); err != nil {
		return Draft{}, err
	}

	s.drafts[ck] = draft
	s.revisions[ck] = draft.Revision
	s.keys[ck] = key
	s.records++
	return draft.clone(), nil
}

// Delete removes the current draft when expectedRevision matches.
func (s *Store) Delete(key Key, expectedRevision uint64) error {
	if err := key.Validate(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrStoreClosed
	}

	ck := key.canonical()
	current, known := s.revisions[ck]
	if !known {
		return ErrNotFound
	}
	if expectedRevision != current {
		return fmt.Errorf("%w: expected revision %d, current revision %d", ErrConflict, expectedRevision, current)
	}
	if _, ok := s.drafts[ck]; !ok {
		return ErrNotFound
	}
	if current == math.MaxUint64 {
		return ErrRevisionExhausted
	}

	rec := record{
		Operation: operationDelete,
		Key:       key,
		Revision:  current + 1,
		UpdatedAt: s.opts.Now().UTC(),
	}
	if err := s.appendLocked(rec); err != nil {
		return err
	}
	delete(s.drafts, ck)
	s.revisions[ck] = rec.Revision
	s.records++
	return nil
}

// Compact rewrites the store with one record per known key.
func (s *Store) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrStoreClosed
	}
	return s.compactLocked()
}

// Close flushes and closes the store.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.file == nil {
		return nil
	}
	if s.opts.Sync {
		if err := s.file.Sync(); err != nil {
			_ = s.file.Close()
			return fmt.Errorf("sync form draft store: %w", err)
		}
	}
	if err := s.file.Close(); err != nil {
		return fmt.Errorf("close form draft store: %w", err)
	}
	s.file = nil
	return nil
}

func (s *Store) appendLocked(rec record) error {
	if s.file == nil {
		return ErrStoreClosed
	}
	if s.opts.CompactAfter > 0 && s.records >= len(s.keys)+s.opts.CompactAfter {
		if err := s.compactLocked(); err != nil {
			return fmt.Errorf("compact form draft store: %w", err)
		}
	}
	line, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("encode form draft record: %w", err)
	}
	line = append(line, '\n')
	oldSize := s.size
	written, err := s.file.Write(line)
	if err != nil {
		_ = s.file.Truncate(oldSize)
		_, _ = s.file.Seek(oldSize, io.SeekStart)
		return fmt.Errorf("append form draft record: %w", err)
	}
	if written != len(line) {
		_ = s.file.Truncate(oldSize)
		_, _ = s.file.Seek(oldSize, io.SeekStart)
		return fmt.Errorf("append form draft record: short write (%d of %d bytes)", written, len(line))
	}
	if s.opts.Sync {
		if err := s.file.Sync(); err != nil {
			_ = s.file.Truncate(oldSize)
			_, _ = s.file.Seek(oldSize, io.SeekStart)
			return fmt.Errorf("sync form draft record: %w", err)
		}
	}
	s.size += int64(len(line))
	return nil
}

func (s *Store) compactLocked() error {
	records := s.snapshotRecordsLocked()
	dir := filepath.Dir(s.path)
	tmp, err := os.CreateTemp(dir, ".formdraft-*")
	if err != nil {
		return fmt.Errorf("create compacted form draft store: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	for _, rec := range records {
		line, err := json.Marshal(rec)
		if err != nil {
			_ = tmp.Close()
			return fmt.Errorf("encode compacted form draft record: %w", err)
		}
		if _, err := tmp.Write(append(line, '\n')); err != nil {
			_ = tmp.Close()
			return fmt.Errorf("write compacted form draft store: %w", err)
		}
	}
	if s.opts.Sync {
		if err := tmp.Sync(); err != nil {
			_ = tmp.Close()
			return fmt.Errorf("sync compacted form draft store: %w", err)
		}
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close compacted form draft store: %w", err)
	}

	old := s.file
	s.file = nil
	if err := old.Close(); err != nil {
		reopened, reopenErr := os.OpenFile(s.path, os.O_RDWR|os.O_APPEND, 0o600)
		if reopenErr != nil {
			s.file = nil
		} else {
			s.file = reopened
			_ = s.seekEndLocked()
		}
		return fmt.Errorf("close form draft store before compaction: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		reopened, reopenErr := os.OpenFile(s.path, os.O_RDWR|os.O_APPEND, 0o600)
		if reopenErr != nil {
			s.file = nil
		} else {
			s.file = reopened
			_ = s.seekEndLocked()
		}
		return fmt.Errorf("replace compacted form draft store: %w", err)
	}

	reopened, err := os.OpenFile(s.path, os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("reopen compacted form draft store: %w", err)
	}
	s.file = reopened
	if err := s.seekEndLocked(); err != nil {
		_ = reopened.Close()
		s.file = nil
		return err
	}
	s.records = len(records)
	return nil
}

func (s *Store) seekEndLocked() error {
	if s.file == nil {
		return ErrStoreClosed
	}
	offset, err := s.file.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("seek form draft store: %w", err)
	}
	s.size = offset
	return nil
}

func (s *Store) snapshotRecordsLocked() []record {
	keys := make([]string, 0, len(s.keys))
	for key := range s.keys {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	records := make([]record, 0, len(keys))
	for _, key := range keys {
		rec := record{
			Key:      s.keys[key],
			Revision: s.revisions[key],
		}
		if draft, ok := s.drafts[key]; ok {
			rec.Operation = operationSave
			rec.Schema = draft.Schema
			rec.Values = draft.Values
			rec.UpdatedAt = draft.UpdatedAt
		} else {
			rec.Operation = operationDelete
		}
		records = append(records, rec)
	}
	return records
}

func scanRecords(data []byte) (*storeState, bool) {
	state := newStoreState()
	complete := true
	start := 0
	for start < len(data) {
		newline := bytes.IndexByte(data[start:], '\n')
		lineEnd := len(data)
		next := len(data)
		terminated := false
		if newline >= 0 {
			lineEnd = start + newline
			next = lineEnd + 1
			terminated = true
		}
		line := data[start:lineEnd]
		start = next

		if len(bytes.TrimSpace(line)) == 0 {
			if terminated {
				continue
			}
			complete = false
			break
		}
		var rec record
		if err := json.Unmarshal(line, &rec); err != nil {
			complete = false
			continue
		}
		if !applyRecord(state, rec) {
			complete = false
			continue
		}
		state.records++
		if !terminated {
			complete = false
		}
	}
	return state, complete
}

func applyRecord(state *storeState, rec record) bool {
	if rec.Operation != operationSave && rec.Operation != operationDelete {
		return false
	}
	if rec.Revision == 0 || rec.Key.Validate() != nil {
		return false
	}
	ck := rec.Key.canonical()
	current := state.revisions[ck]
	if rec.Revision <= current {
		return false
	}

	switch rec.Operation {
	case operationSave:
		schema, err := normalizeSchema(rec.Schema)
		if err != nil || validateValues(schema, rec.Values) != nil {
			return false
		}
		state.drafts[ck] = Draft{
			Key:       rec.Key,
			Schema:    schema,
			Values:    cloneValues(rec.Values),
			Revision:  rec.Revision,
			UpdatedAt: rec.UpdatedAt,
		}
	case operationDelete:
		delete(state.drafts, ck)
	}

	state.revisions[ck] = rec.Revision
	state.keys[ck] = rec.Key
	return true
}
