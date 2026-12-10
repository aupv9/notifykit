package notifykit

// External delivery requests against a scripted HTTP server: the channels
// encoding, device paths, and the 404s that aren't errors.

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"testing"
	"time"
)

func TestChannelsArePartOfThePublishBody(t *testing.T) {
	server := scripted(t, accepted)
	client := newClient(t, server.url)
	request := durableRequest()
	request.IdempotencyKey = "k"
	request.Channels = &Channels{
		Push: &PushMessage{Title: "Order completed", Body: "SO123", Data: map[string]string{"order_id": "SO123"}},
		Email: &EmailMessage{
			To:      []string{"alice@example.com"},
			Subject: "Order completed",
			HTML:    "<p>Done</p>",
			ReplyTo: "support@example.com",
		},
	}
	if _, err := client.Publish(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"push": map[string]any{"title": "Order completed", "body": "SO123", "data": map[string]any{"order_id": "SO123"}},
		"email": map[string]any{
			"to":       []any{"alice@example.com"},
			"subject":  "Order completed",
			"html":     "<p>Done</p>",
			"reply_to": "support@example.com",
		},
	}
	if got := server.requests()[0].body["channels"]; !reflect.DeepEqual(got, want) {
		t.Fatalf("channels %#v", got)
	}

	// Without channels, no key; with only a bare push, no empty fields.
	server = scripted(t, accepted)
	client = newClient(t, server.url)
	plain := durableRequest()
	if _, err := client.Publish(context.Background(), plain); err != nil {
		t.Fatal(err)
	}
	plain.Channels = &Channels{Push: &PushMessage{Title: "t", Body: "b"}}
	if _, err := client.Publish(context.Background(), plain); err != nil {
		t.Fatal(err)
	}
	seen := server.requests()
	if _, ok := seen[0].body["channels"]; ok {
		t.Fatalf("channels sent without being asked for: %s", seen[0].raw)
	}
	if got := seen[1].body["channels"]; !reflect.DeepEqual(got, map[string]any{"push": map[string]any{"title": "t", "body": "b"}}) {
		t.Fatalf("channels %#v", got)
	}
}

func TestDevicesPathsMethodsAndUnregister404(t *testing.T) {
	noContent := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }
	server := scripted(t,
		noContent,
		noContent,
		reply(404, `{"error":"not_found","message":"no such device for this user"}`),
		reply(200, `{"devices":[{"platform":"apns","token":"a1b2","registered_at":"2026-12-01T10:00:00.5Z"}]}`),
		reply(501, `{"error":"not_enabled","message":"external delivery is not enabled on this server"}`),
	)
	client := newClient(t, server.url, WithToken("user-token"))
	ctx := context.Background()

	if err := client.Devices.Register(ctx, "fcm", "tok:en/1"); err != nil {
		t.Fatal(err)
	}
	seen := server.requests()[0]
	if seen.method != http.MethodPut || seen.url != "/v1/devices" || seen.header.Get("Authorization") != "Bearer user-token" {
		t.Fatalf("%s %s %v", seen.method, seen.url, seen.header)
	}
	if !reflect.DeepEqual(seen.body, map[string]any{"platform": "fcm", "token": "tok:en/1"}) {
		t.Fatalf("body %v", seen.body)
	}

	removed, err := client.Devices.Unregister(ctx, "fcm", "tok:en/1")
	if err != nil || !removed {
		t.Fatalf("removed %v, err %v", removed, err)
	}
	if seen := server.requests()[1]; seen.method != http.MethodDelete || seen.url != "/v1/devices/fcm/tok:en%2F1" {
		t.Fatalf("%s %s", seen.method, seen.url)
	}
	removed, err = client.Devices.Unregister(ctx, "fcm", "tok:en/1")
	if err != nil || removed {
		t.Fatalf("a 404 is false, not an error: removed %v, err %v", removed, err)
	}

	devices, err := client.Devices.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := []Device{{Platform: "apns", Token: "a1b2", RegisteredAt: time.Date(2026, 12, 1, 10, 0, 0, 500_000_000, time.UTC)}}
	if !reflect.DeepEqual(devices, want) {
		t.Fatalf("devices %+v", devices)
	}

	err = client.Devices.Register(ctx, "fcm", "x")
	var apiErr *APIError
	if !asAPIError(err, &apiErr) || apiErr.Status != 501 || apiErr.Code != "not_enabled" {
		t.Fatalf("err %v", err)
	}
}

func TestDeliveryReportDecodingAnd404(t *testing.T) {
	server := scripted(t,
		reply(200, `{"dispatching":false,"deliveries":[
			{"channel":"push","destination":"fcm:…a1b2c3","recipient":"alice","state":"pending","attempts":2,"last_error":"503 Service Unavailable","next_attempt_at":"2026-12-01T10:00:05Z"},
			{"channel":"webhook","destination":"billing","state":"delivered","attempts":1,"delivered_at":"2026-12-01T10:00:01Z"}]}`),
		reply(404, `{"error":"not_found","message":"no such durable notification in this tenant"}`),
		reply(403, `{"error":"forbidden_tenant","message":"not allowed to read tenant other"}`),
	)
	client := newClient(t, server.url, WithToken("service-token"))
	ctx := context.Background()

	report, err := client.DeliveryReport(ctx, "acme", "n/1")
	if err != nil {
		t.Fatal(err)
	}
	if got := server.requests()[0].url; got != "/v1/notifications/n%2F1/deliveries?tenant_id=acme" {
		t.Fatalf("url %s", got)
	}
	want := &DeliveryReport{
		Dispatching: false,
		Deliveries: []DeliveryStatus{
			{
				Channel:       "push",
				Destination:   "fcm:…a1b2c3",
				Recipient:     "alice",
				State:         DeliveryPending,
				Attempts:      2,
				LastError:     "503 Service Unavailable",
				NextAttemptAt: time.Date(2026, 12, 1, 10, 0, 5, 0, time.UTC),
			},
			{
				Channel:     "webhook",
				Destination: "billing",
				State:       DeliveryDelivered,
				Attempts:    1,
				DeliveredAt: time.Date(2026, 12, 1, 10, 0, 1, 0, time.UTC),
			},
		},
	}
	if !reflect.DeepEqual(report, want) {
		t.Fatalf("report %+v", report)
	}

	report, err = client.DeliveryReport(ctx, "acme", "unknown")
	if err != nil || report != nil {
		t.Fatalf("a 404 is nil, not an error: report %+v, err %v", report, err)
	}
	_, err = client.DeliveryReport(ctx, "other", "n1")
	var apiErr *APIError
	if !asAPIError(err, &apiErr) || apiErr.Status != 403 || apiErr.Code != "forbidden_tenant" {
		t.Fatalf("err %v", err)
	}
}

func asAPIError(err error, target **APIError) bool {
	return errors.As(err, target)
}
