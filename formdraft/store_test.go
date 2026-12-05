package formdraft

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func openTestStore(t *testing.T, path string) *Store {
	t.Helper()
	store, err := Open(path, Options{Sync: true, CompactAfter: -1})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})
	return store
}

func TestStoreRestoresLatestDraftAfterReopen(t *testing.T) {
	r := require.New(t)
	path := filepath.Join(t.TempDir(), "drafts.jsonl")
	key := Key{Session: "desk-1", Tab: "window-a", Form: "/register"}
	schema := NewSchema("name", "phone")

	first := openTestStore(t, path)
	saved, err := first.Save(key, schema, Values{"name": "Ada"}, 0)
	r.NoError(err)
	r.EqualValues(1, saved.Revision)

	saved, err = first.Save(key, schema, Values{"name": "Ada", "phone": "10086"}, saved.Revision)
	r.NoError(err)
	r.EqualValues(2, saved.Revision)
	r.NoError(first.Close())

	reopened := openTestStore(t, path)
	restored, err := reopened.Load(key, schema)
	r.NoError(err)
	r.EqualValues(2, restored.Revision)
	r.Equal("Ada", restored.Values["name"])
	r.Equal("10086", restored.Values["phone"])

	_, err = reopened.Save(key, schema, Values{"name": "Stale"}, 0)
	r.ErrorIs(err, ErrConflict)

	restored.Values["name"] = "mutated by caller"
	restored, err = reopened.Load(key, schema)
	r.NoError(err)
	r.Equal("Ada", restored.Values["name"])
}

func TestStoreKeepsWindowsSeparateAndRejectsStaleWrites(t *testing.T) {
	r := require.New(t)
	store := openTestStore(t, filepath.Join(t.TempDir(), "drafts.jsonl"))
	schema := NewSchema("name")
	left := Key{Session: "desk-1", Tab: "left", Form: "/register"}
	right := Key{Session: "desk-1", Tab: "right", Form: "/register"}

	leftDraft, err := store.Save(left, schema, Values{"name": "Left"}, 0)
	r.NoError(err)
	rightDraft, err := store.Save(right, schema, Values{"name": "Right"}, 0)
	r.NoError(err)
	r.EqualValues(1, leftDraft.Revision)
	r.EqualValues(1, rightDraft.Revision)

	_, err = store.Save(left, schema, Values{"name": "Stale"}, 0)
	r.ErrorIs(err, ErrConflict)

	leftDraft, err = store.Save(left, schema, Values{"name": "Left updated"}, leftDraft.Revision)
	r.NoError(err)
	r.EqualValues(2, leftDraft.Revision)

	gotLeft, err := store.Load(left, schema)
	r.NoError(err)
	r.Equal("Left updated", gotLeft.Values["name"])
	gotRight, err := store.Load(right, schema)
	r.NoError(err)
	r.Equal("Right", gotRight.Values["name"])
}

func TestStoreSeparatesFormsAtDifferentAddresses(t *testing.T) {
	r := require.New(t)
	store := openTestStore(t, filepath.Join(t.TempDir(), "drafts.jsonl"))
	schema := NewSchema("name", "service")
	register := Key{Session: "desk-1", Tab: "left", Form: "/register"}
	appointment := Key{Session: "desk-1", Tab: "left", Form: "/appointment"}

	_, err := store.Save(register, schema, Values{"name": "Ada"}, 0)
	r.NoError(err)
	_, err = store.Save(appointment, schema, Values{"service": "repair"}, 0)
	r.NoError(err)

	gotRegister, err := store.Load(register, schema)
	r.NoError(err)
	r.Equal("Ada", gotRegister.Values["name"])
	r.Empty(gotRegister.Values["service"])

	gotAppointment, err := store.Load(appointment, schema)
	r.NoError(err)
	r.Equal("repair", gotAppointment.Values["service"])
	r.Empty(gotAppointment.Values["name"])
}

func TestStoreRejectsChangedSchemaAndUnknownFields(t *testing.T) {
	r := require.New(t)
	store := openTestStore(t, filepath.Join(t.TempDir(), "drafts.jsonl"))
	key := Key{Session: "desk-1", Tab: "left", Form: "/register"}
	oldSchema := NewSchema("old_name", "old_phone")
	newSchema := NewSchema("name", "phone")

	saved, err := store.Save(key, oldSchema, Values{"old_name": "Ada"}, 0)
	r.NoError(err)
	r.EqualValues(1, saved.Revision)

	incompatible, err := store.Load(key, newSchema)
	r.ErrorIs(err, ErrSchemaMismatch)
	r.EqualValues(1, incompatible.Revision)
	r.Nil(incompatible.Values)

	_, err = store.Save(key, newSchema, Values{"old_name": "Ada"}, incompatible.Revision)
	r.ErrorIs(err, ErrUnknownField)

	saved, err = store.Save(key, newSchema, Values{"name": "Ada"}, incompatible.Revision)
	r.NoError(err)
	r.EqualValues(2, saved.Revision)
	got, err := store.Load(key, newSchema)
	r.NoError(err)
	r.Equal("Ada", got.Values["name"])

	_, err = store.Load(key, oldSchema)
	r.ErrorIs(err, ErrSchemaMismatch)
}

func TestStoreAllowsPartialValues(t *testing.T) {
	r := require.New(t)
	store := openTestStore(t, filepath.Join(t.TempDir(), "drafts.jsonl"))
	key := Key{Session: "desk-1", Tab: "left", Form: "/register"}
	schema := NewSchema("name", "phone")

	saved, err := store.Save(key, schema, Values{"name": "Ada"}, 0)
	r.NoError(err)
	r.Equal("Ada", saved.Values["name"])
	r.Empty(saved.Values["phone"])
}

func TestStoreRecoversFromInterruptedTail(t *testing.T) {
	r := require.New(t)
	path := filepath.Join(t.TempDir(), "drafts.jsonl")
	key := Key{Session: "desk-1", Tab: "left", Form: "/register"}
	schema := NewSchema("name")

	store := openTestStore(t, path)
	_, err := store.Save(key, schema, Values{"name": "first"}, 0)
	r.NoError(err)
	saved, err := store.Save(key, schema, Values{"name": "second"}, 1)
	r.NoError(err)
	r.EqualValues(2, saved.Revision)
	r.NoError(store.Close())

	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	r.NoError(err)
	_, err = file.WriteString(`{"op":"save","key":{"session":"desk-1"`)
	r.NoError(err)
	r.NoError(file.Close())

	reopened := openTestStore(t, path)
	got, err := reopened.Load(key, schema)
	r.NoError(err)
	r.EqualValues(2, got.Revision)
	r.Equal("second", got.Values["name"])

	saved, err = reopened.Save(key, schema, Values{"name": "three"}, got.Revision)
	r.NoError(err)
	r.EqualValues(3, saved.Revision)

	data, err := os.ReadFile(path)
	r.NoError(err)
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	r.Len(lines, 2)
	for _, line := range lines {
		var rec record
		r.NoError(json.Unmarshal([]byte(line), &rec))
	}
}

func TestStoreDropsCorruptMiddleRecords(t *testing.T) {
	r := require.New(t)
	path := filepath.Join(t.TempDir(), "drafts.jsonl")
	key := Key{Session: "desk-1", Tab: "left", Form: "/register"}
	schema := NewSchema("name")

	store := openTestStore(t, path)
	for i := 1; i <= 3; i++ {
		_, err := store.Save(key, schema, Values{"name": fmt.Sprintf("value-%d", i)}, uint64(i-1))
		r.NoError(err)
	}
	r.NoError(store.Close())

	data, err := os.ReadFile(path)
	r.NoError(err)
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	lines[1] = `not-json`
	r.NoError(os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600))

	reopened := openTestStore(t, path)
	got, err := reopened.Load(key, schema)
	r.NoError(err)
	r.EqualValues(3, got.Revision)
	r.Equal("value-3", got.Values["name"])

	compacted, err := os.ReadFile(path)
	r.NoError(err)
	r.NotContains(string(compacted), `"bad"`)
}

func TestStoreConcurrentWritersKeepOnlyOneRevision(t *testing.T) {
	r := require.New(t)
	store := openTestStore(t, filepath.Join(t.TempDir(), "drafts.jsonl"))
	key := Key{Session: "desk-1", Tab: "left", Form: "/register"}
	schema := NewSchema("name")
	_, err := store.Save(key, schema, Values{"name": "base"}, 0)
	r.NoError(err)

	const writers = 16
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make(chan error, writers)
	for i := 0; i < writers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := store.Save(key, schema, Values{"name": fmt.Sprintf("writer-%d", i)}, 1)
			results <- err
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	var successes, conflicts int
	for err := range results {
		switch {
		case err == nil:
			successes++
		case errors.Is(err, ErrConflict):
			conflicts++
		default:
			r.NoError(err)
		}
	}
	r.Equal(1, successes)
	r.Equal(writers-1, conflicts)

	got, err := store.Load(key, schema)
	r.NoError(err)
	r.EqualValues(2, got.Revision)
	r.Contains(got.Values["name"], "writer-")
}

func TestStoreDeleteKeepsRevisionsMonotonic(t *testing.T) {
	r := require.New(t)
	path := filepath.Join(t.TempDir(), "drafts.jsonl")
	store := openTestStore(t, path)
	key := Key{Session: "desk-1", Tab: "left", Form: "/register"}
	schema := NewSchema("name")

	saved, err := store.Save(key, schema, Values{"name": "Ada"}, 0)
	r.NoError(err)
	r.ErrorIs(store.Delete(key, 0), ErrConflict)
	r.NoError(store.Delete(key, saved.Revision))

	_, err = store.Load(key, schema)
	r.ErrorIs(err, ErrNotFound)

	saved, err = store.Save(key, schema, Values{"name": "Again"}, 2)
	r.NoError(err)
	r.EqualValues(3, saved.Revision)

	r.NoError(store.Close())
	reopened := openTestStore(t, path)
	got, err := reopened.Load(key, schema)
	r.NoError(err)
	r.EqualValues(3, got.Revision)
	r.Equal("Again", got.Values["name"])
}

func TestStoreCompactionPreservesLatestState(t *testing.T) {
	r := require.New(t)
	path := filepath.Join(t.TempDir(), "drafts.jsonl")
	store, err := Open(path, Options{Sync: true, CompactAfter: 2})
	r.NoError(err)
	t.Cleanup(func() {
		r.NoError(store.Close())
	})
	key := Key{Session: "desk-1", Tab: "left", Form: "/register"}
	schema := NewSchema("name")

	for revision := uint64(0); revision < 4; revision++ {
		_, err := store.Save(key, schema, Values{"name": fmt.Sprintf("value-%d", revision)}, revision)
		r.NoError(err)
	}
	r.NoError(store.Close())

	reopened := openTestStore(t, path)
	got, err := reopened.Load(key, schema)
	r.NoError(err)
	r.EqualValues(4, got.Revision)
	r.Equal("value-3", got.Values["name"])

	data, err := os.ReadFile(path)
	r.NoError(err)
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	r.Len(lines, 2)
}

func TestStoreRejectsInvalidKeysAndSchemas(t *testing.T) {
	r := require.New(t)
	store := openTestStore(t, filepath.Join(t.TempDir(), "drafts.jsonl"))

	_, err := store.Save(Key{Session: " ", Tab: "left", Form: "/register"}, NewSchema("name"), nil, 0)
	r.ErrorContains(err, "session")
	_, err = store.Save(Key{Session: "desk-1", Tab: "left", Form: "/register"}, NewSchema(), nil, 0)
	r.ErrorContains(err, "at least one field")
	_, err = store.Save(Key{Session: "desk-1", Tab: "left", Form: "/register"}, NewSchema("name", "name"), nil, 0)
	r.ErrorContains(err, "duplicate")
	_, err = store.Save(Key{Session: "desk-1", Tab: "left", Form: "/register"}, NewSchema(" "), nil, 0)
	r.ErrorContains(err, "empty field")
}
