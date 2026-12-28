// Package mailbox provides ESP/service-peer sync cursors over an Entmoot store.
//
// ESP means Entmoot Service Provider: an always-on service peer that can sync,
// notify, and relay already-signed messages for mobile/intermittent clients.
// Mailbox state is local ESP state. It does not change Entmoot consensus,
// message ordering, gossip, or reconciliation.
package mailbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"entmoot/pkg/entmoot"
	"entmoot/pkg/entmoot/events"
	"entmoot/pkg/entmoot/store"
)

// ErrInvalidClient is returned when a mailbox client id is empty.
var ErrInvalidClient = errors.New("mailbox: invalid client")

// Cursor identifies the last delivered/read message for one client and group.
type Cursor struct {
	MessageID   entmoot.MessageID `json:"message_id"`
	TimestampMS int64             `json:"timestamp_ms"`
	// Number is the message's arrival number in this node's store. Delivery goes
	// by it (see store.ArrivalReader), not by the date. Cursors stored by older
	// versions have none. Clients acknowledge a message id, never a number.
	Number store.ArrivalNumber `json:"-"`
}

// Store is what the mailbox reads messages from.
type Store interface {
	store.SearchableStore
	store.ArrivalReader
}

// CursorStore persists per-client mailbox cursors.
type CursorStore interface {
	GetCursor(ctx context.Context, groupID entmoot.GroupID, clientID string) (Cursor, error)
	// ReplaceCursor stores next if the stored cursor still is current, zero for
	// none, and reports whether it did.
	ReplaceCursor(ctx context.Context, groupID entmoot.GroupID, clientID string, current, next Cursor) (bool, error)
	Close() error
}

// Service tracks per-client cursors over an existing MessageStore.
type Service struct {
	store   Store
	cursors CursorStore
	sink    events.Sink
}

// NewWithCursorStore returns a mailbox service backed by st and cursors.
func NewWithCursorStore(st Store, cursors CursorStore, sink events.Sink) (*Service, error) {
	if st == nil {
		return nil, errors.New("mailbox: nil store")
	}
	if cursors == nil {
		return nil, errors.New("mailbox: nil cursor store")
	}
	if sink == nil {
		sink = events.NopSink{}
	}
	return &Service{
		store:   st,
		cursors: cursors,
		sink:    sink,
	}, nil
}

// MessagesSince returns the messages that arrived after cursor, in the order
// they arrived. When cursor is zero, the stored client cursor is used. limit <=
// 0 means no limit.
func (s *Service) MessagesSince(ctx context.Context, groupID entmoot.GroupID, clientID string, cursor Cursor, limit int) ([]entmoot.Message, Cursor, error) {
	arrivals, cursor, err := s.arrivalsSince(ctx, groupID, clientID, cursor, limit)
	if err != nil {
		return nil, Cursor{}, err
	}
	messages := make([]entmoot.Message, len(arrivals))
	for i, arrival := range arrivals {
		messages[i] = arrival.Message
	}
	return messages, cursorFromArrivals(cursor, arrivals), nil
}

// arrivalsSince returns what arrived after cursor, or after the stored one when
// cursor is zero, and the cursor it started from.
func (s *Service) arrivalsSince(ctx context.Context, groupID entmoot.GroupID, clientID string, cursor Cursor, limit int) ([]store.Arrival, Cursor, error) {
	if clientID == "" {
		return nil, Cursor{}, ErrInvalidClient
	}
	if cursor == (Cursor{}) {
		var err error
		cursor, err = s.CursorContext(ctx, groupID, clientID)
		if err != nil {
			return nil, Cursor{}, err
		}
	}
	position, err := s.position(ctx, groupID, cursor)
	if err != nil {
		return nil, Cursor{}, err
	}
	arrivals, err := s.store.ArrivalsAfter(ctx, groupID, position, limit)
	if err != nil {
		return nil, Cursor{}, fmt.Errorf("mailbox: read arrivals: %w", err)
	}
	return arrivals, cursor, nil
}

// position returns the arrival number that delivery continues after.
func (s *Service) position(ctx context.Context, groupID entmoot.GroupID, cursor Cursor) (int64, error) {
	if cursor == (Cursor{}) {
		return 0, nil
	}
	position, err := s.store.ArrivalPosition(ctx, groupID, cursor.Number, cursor.MessageID, cursor.TimestampMS)
	if err != nil {
		return 0, fmt.Errorf("mailbox: place cursor: %w", err)
	}
	return position, nil
}

// AckCursor advances the stored cursor for a client and group. Replaying the
// same or an older cursor is idempotent.
func (s *Service) AckCursor(groupID entmoot.GroupID, clientID string, cursor Cursor) error {
	return s.AckCursorContext(context.Background(), groupID, clientID, cursor)
}

// AckCursorContext advances the stored cursor with caller-controlled
// cancellation. Replaying the same or an older cursor is idempotent.
func (s *Service) AckCursorContext(ctx context.Context, groupID entmoot.GroupID, clientID string, cursor Cursor) error {
	if clientID == "" {
		return ErrInvalidClient
	}
	if cursor == (Cursor{}) {
		return nil
	}
	position, err := s.position(ctx, groupID, cursor)
	if err != nil {
		return err
	}
	// Each round that does not store means that another ack did.
	for {
		current, err := s.CursorContext(ctx, groupID, clientID)
		if err != nil {
			return err
		}
		if current != (Cursor{}) {
			currentPosition, err := s.position(ctx, groupID, current)
			if err != nil {
				return err
			}
			if position <= currentPosition {
				return nil
			}
		}
		replaced, err := s.cursors.ReplaceCursor(ctx, groupID, clientID, current, cursor)
		if err != nil {
			return err
		}
		if replaced {
			break
		}
	}
	s.sink.Emit(events.Event{
		Type:      events.TypeMailboxCursorAdvanced,
		GroupID:   groupID,
		MessageID: cursor.MessageID,
		ClientID:  clientID,
		At:        time.Now(),
	})
	return nil
}

// Cursor returns the stored cursor for clientID in groupID.
func (s *Service) Cursor(groupID entmoot.GroupID, clientID string) Cursor {
	cursor, _ := s.CursorContext(context.Background(), groupID, clientID)
	return cursor
}

// CursorContext returns the stored cursor for clientID in groupID with
// caller-controlled cancellation.
func (s *Service) CursorContext(ctx context.Context, groupID entmoot.GroupID, clientID string) (Cursor, error) {
	if clientID == "" {
		return Cursor{}, ErrInvalidClient
	}
	return s.cursors.GetCursor(ctx, groupID, clientID)
}

// UnreadCount returns the number of messages after the stored cursor.
func (s *Service) UnreadCount(ctx context.Context, groupID entmoot.GroupID, clientID string) (int, error) {
	cursor, err := s.CursorContext(ctx, groupID, clientID)
	if err != nil {
		return 0, err
	}
	position, err := s.position(ctx, groupID, cursor)
	if err != nil {
		return 0, err
	}
	count, err := s.store.CountArrivalsAfter(ctx, groupID, position)
	if err != nil {
		return 0, fmt.Errorf("mailbox: count unread: %w", err)
	}
	return count, nil
}

func cursorFromArrivals(fallback Cursor, arrivals []store.Arrival) Cursor {
	if len(arrivals) == 0 {
		return fallback
	}
	return cursorAt(arrivals[len(arrivals)-1])
}

func cursorAt(arrival store.Arrival) Cursor {
	return Cursor{MessageID: arrival.Message.ID, TimestampMS: arrival.Message.Timestamp, Number: arrival.ArrivalNumber}
}
