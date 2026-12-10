package notifykit

// Webhook endpoint requests against a scripted HTTP server: bodies, paths,
// the 404s that aren't errors, and what is retried.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"testing"
	"time"
)

const endpointJSON = `{"id":"wh_1","url":"https://hooks.example.com/a","description":"orders",` +
	`"event_types":["ORDER_*"],"enabled":%s,"created_at":"2026-12-01T10:00:00Z",` +
	`"updated_at":"2026-12-01T10:00:01.5Z"%s}`

func endpointReply(status int, enabled string, extra string) http.HandlerFunc {
	return reply(status, fmt.Sprintf(endpointJSON, enabled, extra))
}

func TestWebhookBodiesPathsDecodingAnd404s(t *testing.T) {
	notFound := reply(404, `{"error":"not_found","message":"no such webhook endpoint"}`)
	server := scripted(t,
		endpointReply(201, "true", `,"secret":"whsec_first"`),
		reply(200, `{"endpoints":[`+fmt.Sprintf(endpointJSON, "true", "")+`]}`),
		endpointReply(200, "true", ""),
		endpointReply(200, "false", ""),
		endpointReply(200, "true", `,"secret":"whsec_new","previous_secret_expires_at":"2026-12-02T10:00:00Z"`),
		reply(204, ""),
		notFound,
	)
	hooks := newClient(t, server.url, WithToken("service")).Webhooks
	ctx := context.Background()

	created, err := hooks.Create(ctx, "acme", NewWebhookEndpoint{
		URL:         "https://hooks.example.com/a",
		Description: "orders",
		EventTypes:  []string{"ORDER_*"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if created.Secret != "whsec_first" || !reflect.DeepEqual(created.EventTypes, []string{"ORDER_*"}) ||
		!created.UpdatedAt.Equal(time.Date(2026, 12, 1, 10, 0, 1, 500_000_000, time.UTC)) {
		t.Fatalf("created %+v", created)
	}
	listed, err := hooks.List(ctx, "acme")
	if err != nil || len(listed) != 1 || listed[0].Secret != "" {
		t.Fatalf("listed %+v, %v", listed, err)
	}
	if got, err := hooks.Get(ctx, "acme", "wh_1"); err != nil || got.ID != "wh_1" {
		t.Fatalf("get %+v, %v", got, err)
	}
	disabled := false
	updated, err := hooks.Update(ctx, "acme", "wh_1", WebhookEndpointUpdate{Enabled: &disabled})
	if err != nil || updated.Enabled {
		t.Fatalf("update %+v, %v", updated, err)
	}
	rotated, err := hooks.RotateSecret(ctx, "acme", "wh_1", time.Minute)
	if err != nil || rotated.Secret != "whsec_new" ||
		!rotated.PreviousSecretExpiresAt.Equal(time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("rotate %+v, %v", rotated, err)
	}
	if removed, err := hooks.Delete(ctx, "acme", "wh_1"); err != nil || !removed {
		t.Fatalf("delete %v, %v", removed, err)
	}

	// 404s: nil or false, not errors.
	if got, err := hooks.Get(ctx, "acme", "a/b c"); err != nil || got != nil {
		t.Fatalf("get missing %+v, %v", got, err)
	}
	url := "https://elsewhere.example.com"
	if got, err := hooks.Update(ctx, "acme", "x", WebhookEndpointUpdate{URL: &url}); err != nil || got != nil {
		t.Fatalf("update missing %+v, %v", got, err)
	}
	if removed, err := hooks.Delete(ctx, "acme", "x"); err != nil || removed {
		t.Fatalf("delete missing %v, %v", removed, err)
	}
	if got, err := hooks.RotateSecret(ctx, "acme", "x", 0); err != nil || got != nil {
		t.Fatalf("rotate missing %+v, %v", got, err)
	}

	seen := server.requests()
	var calls []string
	for _, request := range seen {
		calls = append(calls, request.method+" "+request.url)
	}
	want := []string{
		"POST /v1/webhooks?tenant_id=acme",
		"GET /v1/webhooks?tenant_id=acme",
		"GET /v1/webhooks/wh_1?tenant_id=acme",
		"PATCH /v1/webhooks/wh_1?tenant_id=acme",
		"POST /v1/webhooks/wh_1/rotate-secret?tenant_id=acme",
		"DELETE /v1/webhooks/wh_1?tenant_id=acme",
		"GET /v1/webhooks/a%2Fb%20c?tenant_id=acme",
		"PATCH /v1/webhooks/x?tenant_id=acme",
		"DELETE /v1/webhooks/x?tenant_id=acme",
		"POST /v1/webhooks/x/rotate-secret?tenant_id=acme",
	}
	if !reflect.DeepEqual(calls, want) {
		t.Fatalf("calls\n%v\nwant\n%v", calls, want)
	}
	if got := seen[0].body; !reflect.DeepEqual(got, map[string]any{
		"url": "https://hooks.example.com/a", "description": "orders",
		"event_types": []any{"ORDER_*"}, "enabled": true,
	}) {
		t.Fatalf("create body %s", seen[0].raw)
	}
	if got := seen[3].body; !reflect.DeepEqual(got, map[string]any{"enabled": false}) {
		t.Fatalf("only what changes: %s", seen[3].raw)
	}
	if got := seen[4].body; !reflect.DeepEqual(got, map[string]any{"grace_secs": float64(60)}) {
		t.Fatalf("rotate body %s", seen[4].raw)
	}
	if got := seen[9].raw; got != "{}" {
		t.Fatalf("no grace: the server's default: %s", got)
	}
}

func TestWebhookCreateAndRotateNotRetriedListIs(t *testing.T) {
	refused := scripted(t, unavailable)
	hooks := newClient(t, refused.url, WithToken("service"), WithMaxRetries(1)).Webhooks
	ctx := context.Background()
	var apiErr *APIError
	if _, err := hooks.Create(ctx, "acme", NewWebhookEndpoint{URL: "https://hooks.example.com/a"}); !errors.As(err, &apiErr) || apiErr.Status != 503 {
		t.Fatalf("create: %v", err)
	}
	if _, err := hooks.RotateSecret(ctx, "acme", "wh_1", 0); !errors.As(err, &apiErr) {
		t.Fatalf("rotate: %v", err)
	}
	if n := len(refused.requests()); n != 2 {
		t.Fatalf("one attempt each, got %d requests", n)
	}

	flaky := scripted(t, unavailable, reply(200, `{"endpoints":[`+fmt.Sprintf(endpointJSON, "true", "")+`]}`))
	listed, err := newClient(t, flaky.url, WithToken("service"), WithMaxRetries(1)).Webhooks.List(ctx, "acme")
	if err != nil || len(listed) != 1 || len(flaky.requests()) != 2 {
		t.Fatalf("list %+v, %v, %d requests", listed, err, len(flaky.requests()))
	}
}
