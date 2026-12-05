# formdraft

`formdraft` stores partially completed forms so they survive refreshes,
concurrent windows, and application restarts.

Drafts are keyed by session, tab, and form address. Use a stable per-window id
from `sessionStorage`; do not use `localStorage` for the tab id because every
window would share it.

```go
store, err := formdraft.Open("tmp/form-drafts.jsonl", formdraft.Options{
	Sync: true,
})
if err != nil {
	return err
}
defer store.Close()

schema := formdraft.NewSchema("name", "phone", "address")
key := formdraft.Key{
	Session: sessionID,
	Tab:     tabID,
	Form:    r.URL.Path,
}

draft, err := store.Load(key, schema)
switch {
case errors.Is(err, formdraft.ErrNotFound),
	errors.Is(err, formdraft.ErrSchemaMismatch):
	draft = formdraft.Draft{Revision: draft.Revision}
case err != nil:
	return err
}

// Render draft.Values. Send draft.Revision back with the next autosave.
next, err := store.Save(key, schema, values, draft.Revision)
```

Each save advances the key's revision. A request with an older revision gets
`ErrConflict` and leaves the newer draft untouched. Different tabs therefore
do not overwrite each other, and two rapid submissions from the same tab
cannot let the first writer win over the second.

`Load` compares the persisted field names with the current schema. A mismatch
returns `ErrSchemaMismatch` without values, so an old template cannot render a
partial form. `Save` rejects unknown fields for the same reason.

The backing file is an append-only JSONL log. Startup validates every record,
keeps the newest valid revision for each key, and rewrites the file without
malformed records. A process interrupted in the middle of a write therefore
recovers the last complete draft and continues with the next revision.
