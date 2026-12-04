package eventstream

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const defaultKeepAlive = 15 * time.Second

// HandlerOptions customizes request identity and idle keep-alives.
//
// SessionID and TabID default to query parameters (session, tab) and headers
// (X-Session-ID, X-Tab-ID). Topic defaults to the topic query/header, or "*"
// for all topics. KeepAlive defaults to 15 seconds; a negative value disables
// keep-alives. WriteTimeout bounds a stalled browser write when positive.
type HandlerOptions struct {
	SessionID func(*http.Request) string
	TabID     func(*http.Request) string
	Topic     func(*http.Request) string
	KeepAlive time.Duration
	// WriteTimeout bounds one blocked write to the browser. Zero disables it.
	WriteTimeout time.Duration
}

// Handler returns an SSE endpoint. A tab identifies one stream; reconnecting
// with the same session, tab, and topic replaces its previous subscription.
func (h *Hub) Handler(opts ...HandlerOptions) http.Handler {
	options := HandlerOptions{KeepAlive: defaultKeepAlive}
	if len(opts) > 0 {
		options = opts[0]
		if options.KeepAlive == 0 {
			options.KeepAlive = defaultKeepAlive
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.serveStream(w, r, options)
	})
}

// ServeHTTP implements http.Handler with the default options.
func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	options := HandlerOptions{KeepAlive: defaultKeepAlive}
	h.serveStream(w, r, options)
}

func (h *Hub) serveStream(w http.ResponseWriter, r *http.Request, opts HandlerOptions) {
	sessionID := requestValue(r, opts.SessionID, "X-Session-ID", "session", "session_id", "sid")
	tabID := requestValue(r, opts.TabID, "X-Tab-ID", "tab", "tab_id")
	topic := requestValue(r, opts.Topic, "X-Topic", "topic", "topic_id")
	if topic == "" {
		topic = "*"
	}
	if sessionID == "" || tabID == "" {
		http.Error(w, "session and tab are required", http.StatusBadRequest)
		return
	}

	lastID := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	if lastID == "" {
		for _, key := range []string{"last_event_id", "lastEventId", "last-event-id"} {
			if value := strings.TrimSpace(r.URL.Query().Get(key)); value != "" {
				lastID = value
				break
			}
		}
	}

	es, err := newStreamWriter(w, opts.WriteTimeout)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("X-Accel-Buffering", "no")
	es.Flush()

	subscription, err := h.Subscribe(sessionID, tabID, topic, lastID)
	if err != nil {
		var cursorErr *CursorError
		if errors.As(err, &cursorErr) {
			_ = es.WriteReset(cursorErr.Reset())
			return
		}
		_ = es.WriteReset(Reset{Reason: ResetServerClosed})
		return
	}
	defer subscription.Close()

	keepAlive := opts.KeepAlive
	for {
		nextCtx := r.Context()
		cancel := func() {}
		if keepAlive > 0 {
			nextCtx, cancel = context.WithTimeout(r.Context(), keepAlive)
		}
		delivery, err := subscription.Next(nextCtx)
		cancel()
		if err != nil {
			if keepAlive > 0 &&
				errors.Is(err, context.DeadlineExceeded) &&
				r.Context().Err() == nil {
				if err := es.Comment("keepalive"); err != nil {
					return
				}
				continue
			}
			return
		}
		if delivery.Reset != nil {
			_ = es.WriteReset(delivery.Reset)
			return
		}
		if delivery.Event == nil {
			continue
		}

		event := delivery.Event
		err = es.WriteEvent(streamEvent{
			ID:   strconv.FormatUint(event.Position, 10),
			Type: event.Type,
			Data: event,
		})
		if err != nil {
			return
		}
		subscription.Ack(event.Position)
	}
}

func requestValue(req *http.Request, custom func(*http.Request) string, header string, queryKeys ...string) string {
	if custom != nil {
		return strings.TrimSpace(custom(req))
	}
	for _, key := range queryKeys {
		if value := strings.TrimSpace(req.URL.Query().Get(key)); value != "" {
			return value
		}
	}
	return strings.TrimSpace(req.Header.Get(header))
}
