package eventstream

import (
	"errors"
	"fmt"
)

// ResetReason describes why a stream must restart instead of resuming.
type ResetReason string

const (
	// ResetInvalidCursor means Last-Event-ID could not be parsed.
	ResetInvalidCursor ResetReason = "invalid_cursor"
	// ResetCursorExpired means the cursor is older than the retained log window.
	ResetCursorExpired ResetReason = "cursor_expired"
	// ResetCursorAhead means the cursor is newer than the current log.
	ResetCursorAhead ResetReason = "cursor_ahead"
	// ResetSlowConsumer means a tab did not consume events fast enough.
	ResetSlowConsumer ResetReason = "slow_consumer"
	// ResetSuperseded means a newer connection replaced the existing subscription.
	ResetSuperseded ResetReason = "superseded"
	// ResetServerClosed means the hub stopped while the stream was open.
	ResetServerClosed ResetReason = "server_closed"
)

var (
	ErrInvalidCursor = errors.New("invalid event cursor")
	ErrCursorExpired = errors.New("event cursor is outside the retention window")
	ErrCursorAhead   = errors.New("event cursor is ahead of the event log")
	ErrHubClosed     = errors.New("event hub is closed")
)

// Reset tells the page that it cannot resume and must rebuild its state.
type Reset struct {
	Reason   ResetReason `json:"reason"`
	Cursor   uint64      `json:"cursor,omitempty"`
	Oldest   uint64      `json:"oldest,omitempty"`
	Latest   uint64      `json:"latest,omitempty"`
	CursorID string      `json:"cursor_id,omitempty"`
}

// CursorError is returned when a cursor cannot be replayed.
type CursorError struct {
	Reason ResetReason
	Cursor uint64
	Text   string
	Oldest uint64
	Latest uint64
}

func (e *CursorError) Error() string {
	switch e.Reason {
	case ResetInvalidCursor:
		return fmt.Sprintf("%v: %q", ErrInvalidCursor, e.Text)
	case ResetCursorExpired:
		return fmt.Sprintf("%v: cursor=%d oldest=%d latest=%d", ErrCursorExpired, e.Cursor, e.Oldest, e.Latest)
	case ResetCursorAhead:
		return fmt.Sprintf("%v: cursor=%d oldest=%d latest=%d", ErrCursorAhead, e.Cursor, e.Oldest, e.Latest)
	default:
		return fmt.Sprintf("event cursor cannot be resumed: %s", e.Reason)
	}
}

func (e *CursorError) Unwrap() error {
	switch e.Reason {
	case ResetInvalidCursor:
		return ErrInvalidCursor
	case ResetCursorExpired:
		return ErrCursorExpired
	case ResetCursorAhead:
		return ErrCursorAhead
	default:
		return nil
	}
}

// Reset returns the page-visible reset instruction for this error.
func (e *CursorError) Reset() Reset {
	return Reset{
		Reason:   e.Reason,
		Cursor:   e.Cursor,
		Oldest:   e.Oldest,
		Latest:   e.Latest,
		CursorID: e.Text,
	}
}
