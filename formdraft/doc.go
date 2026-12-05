// Package formdraft provides durable, per-window form drafts for
// server-rendered applications.
//
// A draft is scoped by session, browser tab, and form address. Saves carry
// monotonic revisions so a stale write cannot replace a newer one. The store
// persists drafts as an append-only JSONL file, validates every record on
// startup, and drops an incomplete tail left by an interrupted write.
package formdraft
