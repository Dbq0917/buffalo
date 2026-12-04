// Package eventstream provides a durable event log, bounded per-tab
// distribution, and a resumable server-sent events endpoint for Buffalo apps.
//
// The log assigns a stable, monotonically increasing position to every event.
// On reconnect, Last-Event-ID is replayed from that position. If a cursor is
// outside the retained window, or a tab falls too far behind, the page receives
// a reset event and restarts from the current position instead of receiving an
// unbounded backlog.
package eventstream
