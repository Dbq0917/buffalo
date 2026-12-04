# eventstream

`eventstream` adds a durable, resumable event stream to a Buffalo app.

```go
log, err := eventstream.OpenLog("tmp/events.jsonl", eventstream.LogOptions{
	MaxEvents: 10_000,
	Sync:      true,
})
if err != nil {
	return err
}
defer log.Close()

hub := eventstream.NewHub(log, eventstream.HubOptions{BufferSize: 64})
defer hub.Close()

app.ANY("/events", buffalo.WrapHandler(hub.Handler()))

position, err := hub.Publish("jobs", "updated", job)
```

The browser URL identifies one stream. Reconnecting with the same values
replaces the old subscription instead of adding a second one:

```js
const stream = new EventSource(
  `/events?session=${sessionID}&tab=${tabID}&topic=jobs`,
);

stream.addEventListener("reset", () => {
  // The saved cursor is outside the retained window or this tab fell behind.
  // Rebuild page state and let EventSource reconnect with no stale cursor.
  location.reload();
});
```

Each normal SSE frame has an `id:` equal to its durable position. The browser
sends that value back as `Last-Event-ID` after a disconnect, and the server
replays only events after that position.

Session, tab, and topic default to the `session`, `tab`, and `topic` query
parameters. They also accept `X-Session-ID`, `X-Tab-ID`, and `X-Topic` headers.
Use `HandlerOptions` when each identity comes from Buffalo session data or a
route parameter instead.

The hub keeps one saved cursor per session/tab/topic. Returning to a page with
the same tab therefore resumes from where that topic stopped, even when the
browser does not send `Last-Event-ID`.
