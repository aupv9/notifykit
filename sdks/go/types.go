package notifykit

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Target is who inside the tenant receives a notification. Make one with
// [ToUser], [ToUsers] or [ToBroadcast]; the zero value is invalid.
type Target struct {
	kind string
	id   string
	ids  []string
}

// ToUser targets one user.
func ToUser(id string) Target { return Target{kind: "user", id: id} }

// ToUsers targets up to 1,000 users.
func ToUsers(ids ...string) Target {
	return Target{kind: "users", ids: append([]string{}, ids...)}
}

// ToBroadcast targets every user of the tenant.
func ToBroadcast() Target { return Target{kind: "broadcast"} }

// MarshalJSON writes `{"type":"user","id":…}`, `{"type":"users","ids":[…]}`
// or `{"type":"broadcast"}`.
func (t Target) MarshalJSON() ([]byte, error) {
	switch t.kind {
	case "user":
		return json.Marshal(struct {
			Type string `json:"type"`
			ID   string `json:"id"`
		}{t.kind, t.id})
	case "users":
		return json.Marshal(struct {
			Type string   `json:"type"`
			IDs  []string `json:"ids"`
		}{t.kind, t.ids})
	case "broadcast":
		return json.Marshal(struct {
			Type string `json:"type"`
		}{t.kind})
	}
	return nil, errors.New("notifykit: empty Target; use ToUser, ToUsers or ToBroadcast")
}

// DeliveryMode is how a notification is delivered.
type DeliveryMode string

const (
	// Ephemeral notifications (the default) are delivered to whoever is
	// connected and never stored.
	Ephemeral DeliveryMode = "ephemeral"
	// Durable notifications are stored before Publish returns, replayed to
	// clients that reconnect, and kept in each recipient's inbox.
	Durable DeliveryMode = "durable"
)

// PublishRequest is a notification to send.
type PublishRequest struct {
	TenantID string
	Target   Target
	// EventType, e.g. ORDER_COMPLETED, is also the SSE event name.
	EventType string
	// DeliveryMode defaults to Ephemeral.
	DeliveryMode DeliveryMode
	// IdempotencyKey deduplicates durable notifications within the tenant:
	// a repeat returns the first receipt with Duplicate set and is not
	// delivered again. Durable notifications without one get a random key,
	// so the client can retry them safely.
	IdempotencyKey string
	// Payload is any value encoding/json can marshal; a json.RawMessage is
	// sent as is. nil is JSON null.
	Payload any
	// Channels asks for external delivery besides streams and the inbox: a
	// push to the recipients' devices, an email. Durable notifications only.
	Channels *Channels
}

type publishBody struct {
	TenantID       string       `json:"tenant_id"`
	Target         Target       `json:"target"`
	EventType      string       `json:"event_type"`
	DeliveryMode   DeliveryMode `json:"delivery_mode"`
	IdempotencyKey string       `json:"idempotency_key,omitempty"`
	Payload        any          `json:"payload"`
	Channels       *Channels    `json:"channels,omitempty"`
}

// Receipt is the server's answer to a publish.
type Receipt struct {
	ID string `json:"id"`
	// Cursor is the notification's position in the tenant's stream; empty
	// for ephemeral notifications.
	Cursor string `json:"cursor,omitempty"`
	// Duplicate is set when the idempotency key was already used: nothing
	// new was sent.
	Duplicate bool `json:"duplicate"`
}

// Notification is a notification as recipients see it.
type Notification struct {
	ID string
	// Cursor is set for durable notifications only. It is opaque: compare
	// cursors only for equality.
	Cursor string
	// Type is the event type it was published with.
	Type      string
	CreatedAt time.Time
	// Payload is the JSON published (null when there was none).
	Payload json.RawMessage
}

// InboxItem is a durable notification in a user's inbox.
type InboxItem struct {
	Notification
	// Read state is per user, shared by all of their devices.
	Read bool
}

// InboxPage is one page of an inbox, newest first.
type InboxPage struct {
	Items []InboxItem
	// NextBefore is the Before of the next page; empty on the last one.
	NextBefore string
}

type wireNotification struct {
	ID        *string         `json:"id"`
	Cursor    string          `json:"cursor"`
	Type      *string         `json:"type"`
	CreatedAt *time.Time      `json:"created_at"`
	Payload   json.RawMessage `json:"payload"`
	Read      *bool           `json:"read"`
}

func (w *wireNotification) notification() (Notification, error) {
	if w.ID == nil || w.Type == nil || w.CreatedAt == nil {
		return Notification{}, errors.New("missing id, type or created_at")
	}
	payload := w.Payload
	if len(payload) == 0 {
		payload = json.RawMessage("null")
	}
	return Notification{
		ID:        *w.ID,
		Cursor:    w.Cursor,
		Type:      *w.Type,
		CreatedAt: *w.CreatedAt,
		Payload:   payload,
	}, nil
}

func decodeNotification(data []byte) (Notification, error) {
	var wire wireNotification
	if err := json.Unmarshal(data, &wire); err != nil {
		return Notification{}, err
	}
	return wire.notification()
}

func decodeInboxPage(data []byte) (*InboxPage, error) {
	var wire struct {
		Items      []wireNotification `json:"items"`
		NextBefore string             `json:"next_before"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return nil, err
	}
	if wire.Items == nil {
		return nil, errors.New("missing items")
	}
	page := &InboxPage{Items: make([]InboxItem, 0, len(wire.Items)), NextBefore: wire.NextBefore}
	for i := range wire.Items {
		notification, err := wire.Items[i].notification()
		if err != nil {
			return nil, fmt.Errorf("item %d: %w", i, err)
		}
		if wire.Items[i].Read == nil {
			return nil, fmt.Errorf("item %d: missing read", i)
		}
		page.Items = append(page.Items, InboxItem{Notification: notification, Read: *wire.Items[i].Read})
	}
	return page, nil
}
