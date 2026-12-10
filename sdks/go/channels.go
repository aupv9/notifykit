package notifykit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

// Channels is the external delivery a durable notification asks for. The
// server validates the content (422 invalid_notification) and refuses
// channels it doesn't have (422 channel_unavailable). Webhooks aren't
// requested here: they are subscriptions configured on the server.
type Channels struct {
	// Push goes to every registered device of every recipient.
	Push *PushMessage `json:"push,omitempty"`
	// Email goes to the listed addresses, one message each.
	Email *EmailMessage `json:"email,omitempty"`
}

// PushMessage is a push notification. Data carries key/value pairs for the
// app (FCM data, APNs custom keys).
type PushMessage struct {
	Title string            `json:"title"`
	Body  string            `json:"body"`
	Data  map[string]string `json:"data,omitempty"`
}

// EmailMessage is sent to each address in To separately. At least one of
// Text and HTML is required.
type EmailMessage struct {
	To      []string `json:"to"`
	Subject string   `json:"subject"`
	Text    string   `json:"text,omitempty"`
	HTML    string   `json:"html,omitempty"`
	ReplyTo string   `json:"reply_to,omitempty"`
}

// Device is a push device registered by the authenticated user.
type Device struct {
	// Platform is "fcm" or "apns".
	Platform     string
	Token        string
	RegisteredAt time.Time
}

// DeliveryState is where one external delivery stands.
type DeliveryState string

const (
	// DeliveryPending is waiting for its first or next attempt.
	DeliveryPending DeliveryState = "pending"
	// DeliveryDelivered reached its destination.
	DeliveryDelivered DeliveryState = "delivered"
	// DeliveryFailed was given up: a permanent error, or out of attempts.
	DeliveryFailed DeliveryState = "failed"
)

// DeliveryStatus is one external delivery of a notification.
type DeliveryStatus struct {
	// Channel is "webhook", "email", "push", …
	Channel string
	// Destination is a webhook endpoint's name, an email address, or a
	// device ("fcm:…a1b2c3": push tokens come back masked).
	Destination string
	// Recipient is whose device it is, for push; empty otherwise.
	Recipient string
	State     DeliveryState
	Attempts  int
	// LastError is empty after a success.
	LastError string
	// NextAttemptAt is set for pending deliveries; zero otherwise.
	NextAttemptAt time.Time
	// DeliveredAt is set once delivered; zero otherwise.
	DeliveredAt time.Time
}

// DeliveryReport is what became of a durable notification's external
// deliveries.
type DeliveryReport struct {
	// Dispatching is set while the notification waits to be dispatched:
	// its deliveries aren't known yet.
	Dispatching bool
	Deliveries  []DeliveryStatus
}

// DeliveryReport returns what became of a durable notification's external
// deliveries (webhooks, email, push), or nil if tenantID has no such
// notification. It needs a service token for the tenant.
func (c *Client) DeliveryReport(ctx context.Context, tenantID, notificationID string) (*DeliveryReport, error) {
	var report *DeliveryReport
	err := c.call(ctx, call{
		method:     http.MethodGet,
		path:       "/v1/notifications/" + url.PathEscape(notificationID) + "/deliveries",
		query:      url.Values{"tenant_id": {tenantID}},
		idempotent: true,
		decode: func(data []byte) (err error) {
			report, err = decodeDeliveryReport(data)
			return err
		},
		notFound: func() { report = nil },
	})
	if err != nil {
		return nil, err
	}
	return report, nil
}

func decodeDeliveryReport(data []byte) (*DeliveryReport, error) {
	var wire struct {
		Dispatching *bool `json:"dispatching"`
		Deliveries  []struct {
			Channel       *string    `json:"channel"`
			Destination   *string    `json:"destination"`
			Recipient     string     `json:"recipient"`
			State         *string    `json:"state"`
			Attempts      *int       `json:"attempts"`
			LastError     string     `json:"last_error"`
			NextAttemptAt *time.Time `json:"next_attempt_at"`
			DeliveredAt   *time.Time `json:"delivered_at"`
		} `json:"deliveries"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return nil, err
	}
	if wire.Dispatching == nil || wire.Deliveries == nil {
		return nil, errors.New("missing dispatching or deliveries")
	}
	report := &DeliveryReport{
		Dispatching: *wire.Dispatching,
		Deliveries:  make([]DeliveryStatus, 0, len(wire.Deliveries)),
	}
	for i, d := range wire.Deliveries {
		if d.Channel == nil || d.Destination == nil || d.State == nil || d.Attempts == nil {
			return nil, fmt.Errorf("delivery %d: missing channel, destination, state or attempts", i)
		}
		state := DeliveryState(*d.State)
		if state != DeliveryPending && state != DeliveryDelivered && state != DeliveryFailed {
			return nil, fmt.Errorf("delivery %d: unknown state %q", i, *d.State)
		}
		status := DeliveryStatus{
			Channel:     *d.Channel,
			Destination: *d.Destination,
			Recipient:   d.Recipient,
			State:       state,
			Attempts:    *d.Attempts,
			LastError:   d.LastError,
		}
		if d.NextAttemptAt != nil {
			status.NextAttemptAt = *d.NextAttemptAt
		}
		if d.DeliveredAt != nil {
			status.DeliveredAt = *d.DeliveredAt
		}
		report.Deliveries = append(report.Deliveries, status)
	}
	return report, nil
}

// Devices are the authenticated user's push devices. Every call is retried
// like any request that is safe to repeat.
type Devices struct {
	client *Client
}

// Register registers a device for push (platform "fcm" or "apns") for this
// user, moving it from whoever had it. Call it whenever the platform hands
// the app a token; registering again is harmless.
func (d *Devices) Register(ctx context.Context, platform, token string) error {
	body, err := json.Marshal(map[string]string{"platform": platform, "token": token})
	if err != nil {
		return err
	}
	return d.client.call(ctx, call{
		method:     http.MethodPut,
		path:       "/v1/devices",
		body:       body,
		idempotent: true,
	})
}

// Unregister removes a device; false if this user had no such device.
func (d *Devices) Unregister(ctx context.Context, platform, token string) (bool, error) {
	removed := true
	err := d.client.call(ctx, call{
		method:     http.MethodDelete,
		path:       "/v1/devices/" + url.PathEscape(platform) + "/" + url.PathEscape(token),
		idempotent: true,
		notFound:   func() { removed = false },
	})
	if err != nil {
		return false, err
	}
	return removed, nil
}

// List returns this user's devices, oldest first.
func (d *Devices) List(ctx context.Context) ([]Device, error) {
	var devices []Device
	err := d.client.call(ctx, call{
		method:     http.MethodGet,
		path:       "/v1/devices",
		idempotent: true,
		decode: func(data []byte) error {
			var wire struct {
				Devices []struct {
					Platform     *string    `json:"platform"`
					Token        *string    `json:"token"`
					RegisteredAt *time.Time `json:"registered_at"`
				} `json:"devices"`
			}
			if err := json.Unmarshal(data, &wire); err != nil {
				return err
			}
			if wire.Devices == nil {
				return errors.New("missing devices")
			}
			devices = make([]Device, 0, len(wire.Devices))
			for i, device := range wire.Devices {
				if device.Platform == nil || device.Token == nil || device.RegisteredAt == nil {
					return fmt.Errorf("device %d: missing platform, token or registered_at", i)
				}
				devices = append(devices, Device{
					Platform:     *device.Platform,
					Token:        *device.Token,
					RegisteredAt: *device.RegisteredAt,
				})
			}
			return nil
		},
	})
	return devices, err
}
