package notifykit

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
)

// Inbox is the authenticated user's inbox: durable notifications, newest
// first, with read state. Every call is retried like any request that is
// safe to repeat.
type Inbox struct {
	client *Client
}

// ListOptions selects an inbox page.
type ListOptions struct {
	// Before is a cursor: only items older than it (a previous page's
	// NextBefore).
	Before string
	// Limit is 1–100; 0 means the server's default (20).
	Limit int
	// Unread lists only unread items.
	Unread bool
}

// List returns one page of the inbox.
func (i *Inbox) List(ctx context.Context, options ListOptions) (*InboxPage, error) {
	query := url.Values{}
	if options.Before != "" {
		query.Set("before", options.Before)
	}
	if options.Limit != 0 {
		query.Set("limit", strconv.Itoa(options.Limit))
	}
	if options.Unread {
		query.Set("unread", "true")
	}
	var page *InboxPage
	err := i.client.call(ctx, call{
		method:     http.MethodGet,
		path:       "/v1/inbox",
		query:      query,
		idempotent: true,
		decode: func(data []byte) (err error) {
			page, err = decodeInboxPage(data)
			return err
		},
	})
	return page, err
}

// UnreadCount returns how many notifications in the inbox are unread.
func (i *Inbox) UnreadCount(ctx context.Context) (int, error) {
	var count int
	err := i.client.call(ctx, call{
		method:     http.MethodGet,
		path:       "/v1/inbox/unread-count",
		idempotent: true,
		decode: func(data []byte) error {
			var body struct {
				Unread *int `json:"unread"`
			}
			if err := json.Unmarshal(data, &body); err != nil {
				return err
			}
			if body.Unread == nil {
				return errors.New("missing unread")
			}
			count = *body.Unread
			return nil
		},
	})
	return count, err
}

// MarkRead marks one notification read. It is an *APIError with status 404
// if the notification isn't in this inbox.
func (i *Inbox) MarkRead(ctx context.Context, id string) error {
	return i.client.call(ctx, call{
		method:     http.MethodPost,
		path:       "/v1/inbox/" + url.PathEscape(id) + "/read",
		idempotent: true,
	})
}

// MarkAllRead marks everything in the inbox read and returns the cursor it
// marked through.
func (i *Inbox) MarkAllRead(ctx context.Context) (string, error) {
	return i.readAll(ctx, []byte(`{}`))
}

// MarkReadThrough marks everything up to and including cursor read and
// returns the cursor it marked through.
func (i *Inbox) MarkReadThrough(ctx context.Context, cursor string) (string, error) {
	body, err := json.Marshal(map[string]string{"through": cursor})
	if err != nil {
		return "", err
	}
	return i.readAll(ctx, body)
}

func (i *Inbox) readAll(ctx context.Context, body []byte) (string, error) {
	var through string
	err := i.client.call(ctx, call{
		method:     http.MethodPost,
		path:       "/v1/inbox/read-all",
		body:       body,
		idempotent: true,
		decode: func(data []byte) error {
			var answer struct {
				ReadThrough *string `json:"read_through"`
			}
			if err := json.Unmarshal(data, &answer); err != nil {
				return err
			}
			if answer.ReadThrough == nil {
				return errors.New("missing read_through")
			}
			through = *answer.ReadThrough
			return nil
		},
	})
	return through, err
}
