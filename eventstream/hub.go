package eventstream

import (
	"context"
	"fmt"
	"strings"
	"sync"
)

const DefaultBufferSize = 64

// HubOptions configures per-tab delivery.
type HubOptions struct {
	// BufferSize bounds live events waiting for each tab. A tab that fills
	// its buffer is marked for reset; other tabs are unaffected.
	BufferSize int
}

// Delivery is either a normal event or a reset instruction.
type Delivery struct {
	Event *Event
	Reset *Reset
}

type cursorKey struct {
	session string
	tab     string
	topic   string
}

type cursorState struct {
	position uint64
	set      bool
}

// Hub durably records events and fan-outs them to bounded tab subscriptions.
type Hub struct {
	log  *Log
	opts HubOptions

	mu      sync.Mutex
	closed  bool
	cursors map[cursorKey]cursorState
	streams map[cursorKey]*Subscription
}

// Subscription delivers a replay snapshot followed by live events.
// Next must be called by a single goroutine. Ack advances the saved cursor
// for the session/tab/topic after the event has been written to the page.
type Subscription struct {
	hub    *Hub
	key    cursorKey
	ch     chan Delivery
	replay []Event
	next   int
}

// NewHub creates a hub. The log remains owned by the caller.
func NewHub(log *Log, opts HubOptions) *Hub {
	if opts.BufferSize <= 0 {
		opts.BufferSize = DefaultBufferSize
	}
	return &Hub{
		log:     log,
		opts:    opts,
		cursors: map[cursorKey]cursorState{},
		streams: map[cursorKey]*Subscription{},
	}
}

// Publish appends an event before distributing it. A failed append is not
// distributed.
func (h *Hub) Publish(topic, eventType string, data any) (Event, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return Event{}, ErrHubClosed
	}
	if h.log == nil {
		return Event{}, fmt.Errorf("event log is not available")
	}

	event, err := h.log.Append(topic, eventType, data)
	if err != nil {
		return event, err
	}
	h.dispatchLocked(event)
	return event, nil
}

// PublishRaw is Publish for pre-encoded JSON data.
func (h *Hub) PublishRaw(topic, eventType string, data []byte) (Event, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return Event{}, ErrHubClosed
	}
	if h.log == nil {
		return Event{}, fmt.Errorf("event log is not available")
	}

	event, err := h.log.AppendRaw(topic, eventType, data)
	if err != nil {
		return event, err
	}
	h.dispatchLocked(event)
	return event, nil
}

func (h *Hub) dispatchLocked(event Event) {
	for key, subscription := range h.streams {
		if key.topic != "" && key.topic != "*" && key.topic != event.Topic {
			continue
		}
		delivery := Delivery{Event: &event}
		select {
		case subscription.ch <- delivery:
		default:
			h.resetStreamLocked(subscription, Reset{
				Reason: ResetSlowConsumer,
				Oldest: h.log.Window().Oldest,
				Latest: h.log.Window().Latest,
			})
		}
	}
}

// Subscribe registers one subscription for session/tab/topic. Reconnecting
// with the same key replaces the previous subscription instead of stacking
// another copy on top of it.
func (h *Hub) Subscribe(sessionID, tabID, topic, lastEventID string) (*Subscription, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, ErrHubClosed
	}
	if h.log == nil {
		return nil, fmt.Errorf("event log is not available")
	}
	if topic == "" {
		topic = "*"
	}
	key := cursorKey{session: sessionID, tab: tabID, topic: topic}
	window := h.log.Window()

	start, setCursor := uint64(0), false
	trimmedID := strings.TrimSpace(lastEventID)
	if trimmedID != "" {
		position, err := ParsePosition(trimmedID)
		if err != nil {
			return nil, &CursorError{
				Reason: ResetInvalidCursor,
				Text:   trimmedID,
				Oldest: window.Oldest,
				Latest: window.Latest,
			}
		}
		if reason := h.log.CursorStatus(position); reason != "" {
			return nil, &CursorError{
				Reason: reason,
				Cursor: position,
				Oldest: window.Oldest,
				Latest: window.Latest,
			}
		}
		start, setCursor = position, true
	} else if saved, ok := h.cursors[key]; ok && saved.set {
		if reason := h.log.CursorStatus(saved.position); reason != "" {
			return nil, &CursorError{
				Reason: reason,
				Cursor: saved.position,
				Oldest: window.Oldest,
				Latest: window.Latest,
			}
		}
		start, setCursor = saved.position, true
	}

	if !setCursor {
		start = window.Latest
	}

	replay, err := h.log.ReplayAfter(start, topic)
	if err != nil {
		return nil, err
	}

	if previous := h.streams[key]; previous != nil {
		h.resetStreamLocked(previous, Reset{
			Reason: ResetSuperseded,
			Cursor: start,
			Oldest: window.Oldest,
			Latest: window.Latest,
		})
	}

	subscription := &Subscription{
		hub:    h,
		key:    key,
		ch:     make(chan Delivery, h.opts.BufferSize),
		replay: replay,
	}
	h.streams[key] = subscription
	h.cursors[key] = cursorState{position: start, set: true}
	return subscription, nil
}

// Next returns the replay snapshot first, then live deliveries.
func (s *Subscription) Next(ctx context.Context) (Delivery, error) {
	if s.next < len(s.replay) {
		event := s.replay[s.next]
		s.next++
		return Delivery{Event: &event}, nil
	}
	select {
	case delivery := <-s.ch:
		return delivery, nil
	case <-ctx.Done():
		return Delivery{}, ctx.Err()
	}
}

// Ack records how far this tab has successfully written its topic.
func (s *Subscription) Ack(position uint64) {
	if s == nil || s.hub == nil {
		return
	}
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	if s.hub.closed {
		return
	}
	saved := s.hub.cursors[s.key]
	if !saved.set || position >= saved.position {
		s.hub.cursors[s.key] = cursorState{
			position: position,
			set:      true,
		}
	}
}

// Close detaches the subscription but keeps the tab cursor in the hub.
func (s *Subscription) Close() {
	if s == nil || s.hub == nil {
		return
	}
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	if current := s.hub.streams[s.key]; current == s {
		delete(s.hub.streams, s.key)
	}
}

func (h *Hub) resetStreamLocked(subscription *Subscription, reset Reset) {
	if subscription == nil {
		return
	}
	for {
		select {
		case <-subscription.ch:
		default:
			goto drained
		}
	}
drained:
	select {
	case subscription.ch <- Delivery{Reset: &reset}:
	default:
	}
	if current := h.streams[subscription.key]; current == subscription {
		delete(h.streams, subscription.key)
	}
}

// Cursor returns the saved position for a session/tab/topic.
func (h *Hub) Cursor(sessionID, tabID, topic string) (uint64, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if topic == "" {
		topic = "*"
	}
	cursor, ok := h.cursors[cursorKey{session: sessionID, tab: tabID, topic: topic}]
	return cursor.position, ok && cursor.set
}

// SubscriberCount reports active subscriptions, mainly for diagnostics/tests.
func (h *Hub) SubscriberCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.streams)
}

// Close marks every active stream for reset and refuses new subscriptions.
func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.closed = true
	for _, subscription := range h.streams {
		h.resetStreamLocked(subscription, Reset{Reason: ResetServerClosed})
	}
	h.streams = map[cursorKey]*Subscription{}
}
