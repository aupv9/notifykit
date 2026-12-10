package notifykit

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"
)

// WebhookEndpoint is a tenant's own webhook endpoint.
type WebhookEndpoint struct {
	// ID is "wh_…"; also the Destination of its deliveries.
	ID          string
	URL         string
	Description string
	// EventTypes it receives; "ORDER_*" matches a prefix; empty: all.
	EventTypes []string
	Enabled    bool
	CreatedAt  time.Time
	UpdatedAt  time.Time
	// PreviousSecretExpiresAt is when a rotated-out secret stops signing
	// too; zero when none does.
	PreviousSecretExpiresAt time.Time
	// Secret ("whsec_…") verifies the webhook-signature header. Only the
	// results of Create and RotateSecret carry it.
	Secret string
}

// NewWebhookEndpoint is what Webhooks.Create registers.
type NewWebhookEndpoint struct {
	URL         string
	Description string
	// EventTypes it receives; "ORDER_*" matches a prefix; empty: all.
	EventTypes []string
	// Disabled registers it without delivering to it yet.
	Disabled bool
}

// WebhookEndpointUpdate changes the fields that are set; nil ones stay.
type WebhookEndpointUpdate struct {
	URL         *string
	Description *string
	EventTypes  *[]string
	Enabled     *bool
}

// Webhooks manages a tenant's own webhook endpoints, with the same service
// token and tenant scope as publishing; the server needs
// channels.tenant_webhooks.enabled. Create and RotateSecret aren't retried
// (a repeat would create a second endpoint or secret); the other calls are.
type Webhooks struct {
	client *Client
}

func webhookPath(id string) string {
	return "/v1/webhooks/" + url.PathEscape(id)
}

func tenantQuery(tenantID string) url.Values {
	return url.Values{"tenant_id": {tenantID}}
}

// Create registers an endpoint. Its Secret is in the result, and only there
// (and in RotateSecret's).
func (w *Webhooks) Create(ctx context.Context, tenantID string, endpoint NewWebhookEndpoint) (*WebhookEndpoint, error) {
	eventTypes := endpoint.EventTypes
	if eventTypes == nil {
		eventTypes = []string{}
	}
	body, err := json.Marshal(map[string]any{
		"url":         endpoint.URL,
		"description": endpoint.Description,
		"event_types": eventTypes,
		"enabled":     !endpoint.Disabled,
	})
	if err != nil {
		return nil, err
	}
	return w.one(ctx, call{
		method:     http.MethodPost,
		path:       "/v1/webhooks",
		query:      tenantQuery(tenantID),
		body:       body,
		idempotent: false,
	}, false)
}

// List returns the tenant's endpoints, oldest first, without secrets.
func (w *Webhooks) List(ctx context.Context, tenantID string) ([]WebhookEndpoint, error) {
	var endpoints []WebhookEndpoint
	err := w.client.call(ctx, call{
		method:     http.MethodGet,
		path:       "/v1/webhooks",
		query:      tenantQuery(tenantID),
		idempotent: true,
		decode: func(data []byte) error {
			var wire struct {
				Endpoints []json.RawMessage `json:"endpoints"`
			}
			if err := json.Unmarshal(data, &wire); err != nil {
				return err
			}
			if wire.Endpoints == nil {
				return errors.New("missing endpoints")
			}
			endpoints = make([]WebhookEndpoint, 0, len(wire.Endpoints))
			for _, raw := range wire.Endpoints {
				endpoint, err := decodeWebhookEndpoint(raw)
				if err != nil {
					return err
				}
				endpoints = append(endpoints, *endpoint)
			}
			return nil
		},
	})
	if err != nil {
		return nil, err
	}
	return endpoints, nil
}

// Get returns an endpoint, or nil if the tenant has no such endpoint.
func (w *Webhooks) Get(ctx context.Context, tenantID, id string) (*WebhookEndpoint, error) {
	return w.one(ctx, call{
		method:     http.MethodGet,
		path:       webhookPath(id),
		query:      tenantQuery(tenantID),
		idempotent: true,
	}, true)
}

// Update changes the fields set in update and returns the endpoint as it
// now is, or nil if the tenant has no such endpoint.
func (w *Webhooks) Update(ctx context.Context, tenantID, id string, update WebhookEndpointUpdate) (*WebhookEndpoint, error) {
	fields := map[string]any{}
	if update.URL != nil {
		fields["url"] = *update.URL
	}
	if update.Description != nil {
		fields["description"] = *update.Description
	}
	if update.EventTypes != nil {
		eventTypes := *update.EventTypes
		if eventTypes == nil {
			eventTypes = []string{}
		}
		fields["event_types"] = eventTypes
	}
	if update.Enabled != nil {
		fields["enabled"] = *update.Enabled
	}
	body, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	return w.one(ctx, call{
		method:     http.MethodPatch,
		path:       webhookPath(id),
		query:      tenantQuery(tenantID),
		body:       body,
		idempotent: true,
	}, true)
}

// Delete removes an endpoint; false if the tenant had no such endpoint.
// Its pending deliveries then fail.
func (w *Webhooks) Delete(ctx context.Context, tenantID, id string) (bool, error) {
	removed := true
	err := w.client.call(ctx, call{
		method:     http.MethodDelete,
		path:       webhookPath(id),
		query:      tenantQuery(tenantID),
		idempotent: true,
		notFound:   func() { removed = false },
	})
	if err != nil {
		return false, err
	}
	return removed, nil
}

// RotateSecret gives the endpoint a new secret, returned in the result. The
// old one keeps signing too for grace (0: the server's default, a day), so
// the receiver can switch without missing deliveries. Nil if the tenant has
// no such endpoint.
func (w *Webhooks) RotateSecret(ctx context.Context, tenantID, id string, grace time.Duration) (*WebhookEndpoint, error) {
	fields := map[string]any{}
	if grace > 0 {
		fields["grace_secs"] = int64(grace / time.Second)
	}
	body, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	return w.one(ctx, call{
		method:     http.MethodPost,
		path:       webhookPath(id) + "/rotate-secret",
		query:      tenantQuery(tenantID),
		body:       body,
		idempotent: false,
	}, true)
}

// one makes a call answered with one endpoint; nil on 404 when nilOn404.
func (w *Webhooks) one(ctx context.Context, request call, nilOn404 bool) (*WebhookEndpoint, error) {
	var endpoint *WebhookEndpoint
	request.decode = func(data []byte) (err error) {
		endpoint, err = decodeWebhookEndpoint(data)
		return err
	}
	if nilOn404 {
		request.notFound = func() { endpoint = nil }
	}
	if err := w.client.call(ctx, request); err != nil {
		return nil, err
	}
	return endpoint, nil
}

func decodeWebhookEndpoint(data []byte) (*WebhookEndpoint, error) {
	var wire struct {
		ID                      *string    `json:"id"`
		URL                     *string    `json:"url"`
		Description             *string    `json:"description"`
		EventTypes              []string   `json:"event_types"`
		Enabled                 *bool      `json:"enabled"`
		CreatedAt               *time.Time `json:"created_at"`
		UpdatedAt               *time.Time `json:"updated_at"`
		PreviousSecretExpiresAt *time.Time `json:"previous_secret_expires_at"`
		Secret                  string     `json:"secret"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return nil, err
	}
	if wire.ID == nil || wire.URL == nil || wire.Description == nil || wire.EventTypes == nil ||
		wire.Enabled == nil || wire.CreatedAt == nil || wire.UpdatedAt == nil {
		return nil, errors.New("missing webhook endpoint fields")
	}
	endpoint := &WebhookEndpoint{
		ID:          *wire.ID,
		URL:         *wire.URL,
		Description: *wire.Description,
		EventTypes:  wire.EventTypes,
		Enabled:     *wire.Enabled,
		CreatedAt:   *wire.CreatedAt,
		UpdatedAt:   *wire.UpdatedAt,
		Secret:      wire.Secret,
	}
	if wire.PreviousSecretExpiresAt != nil {
		endpoint.PreviousSecretExpiresAt = *wire.PreviousSecretExpiresAt
	}
	return endpoint, nil
}
