package notifykit

// Conformance C21–C22 (sdks/README.md): tenant webhook endpoints against the
// harness's servers. Endpoints point at the harness's control server, which
// checks signatures with the secrets registered under /hook-secrets.

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"reflect"
	"testing"
	"time"
)

func TestC21TenantWebhookEndpoints(t *testing.T) {
	harness(t)
	tenant, user := identity()
	ctx := context.Background()
	client := devPublisher(t)
	path := fmt.Sprintf("tenant-%08x", rand.Uint32())

	created, err := client.Webhooks.Create(ctx, tenant, NewWebhookEndpoint{
		URL:         control + "/hooks/" + path,
		Description: "conformance",
		EventTypes:  []string{"WEBHOOK_*"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(created.ID) < 4 || created.ID[:3] != "wh_" || len(created.Secret) < 7 || created.Secret[:6] != "whsec_" {
		t.Fatalf("created %+v", created)
	}
	controlCall(t, http.MethodPut, "/hook-secrets/"+path, map[string]string{"secret": created.Secret})

	sent := mustPublish(t, client, PublishRequest{
		TenantID:     tenant,
		Target:       ToUser(user),
		EventType:    "WEBHOOK_TENANT",
		DeliveryMode: Durable,
		Payload:      map[string]any{"n": 1},
	})
	deadline := time.Now().Add(waitFor)
	for {
		report, err := client.DeliveryReport(ctx, tenant, sent.ID)
		if err != nil || report == nil {
			t.Fatalf("report %+v, %v", report, err)
		}
		var mine *DeliveryStatus
		for i := range report.Deliveries {
			if report.Deliveries[i].Destination == created.ID {
				mine = &report.Deliveries[i]
			}
		}
		if mine != nil && mine.State == DeliveryDelivered {
			if mine.Channel != "webhook" || mine.Attempts != 1 {
				t.Fatalf("delivery %+v", mine)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("never delivered: %+v", report)
		}
		time.Sleep(50 * time.Millisecond)
	}
	var received []map[string]any
	for _, hook := range hooks(t, sent.ID) {
		if hook["path"] == path {
			received = append(received, hook)
		}
	}
	if len(received) != 1 || received[0]["signature_valid"] != true {
		t.Fatalf("received %+v", received)
	}
	if payload := received[0]["body"].(map[string]any)["payload"]; !reflect.DeepEqual(payload, map[string]any{"n": float64(1)}) {
		t.Fatalf("payload %+v", payload)
	}

	listed, err := client.Webhooks.List(ctx, tenant)
	if err != nil || len(listed) != 1 || listed[0].ID != created.ID || listed[0].Secret != "" {
		t.Fatalf("listed %+v, %v", listed, err)
	}
	got, err := client.Webhooks.Get(ctx, tenant, created.ID)
	if err != nil || got == nil || got.URL != control+"/hooks/"+path {
		t.Fatalf("get %+v, %v", got, err)
	}
	enabled := false
	disabled, err := client.Webhooks.Update(ctx, tenant, created.ID, WebhookEndpointUpdate{Enabled: &enabled})
	if err != nil || disabled == nil || disabled.Enabled || !reflect.DeepEqual(disabled.EventTypes, []string{"WEBHOOK_*"}) {
		t.Fatalf("update %+v, %v", disabled, err)
	}
	rotated, err := client.Webhooks.RotateSecret(ctx, tenant, created.ID, 0)
	if err != nil || rotated == nil || len(rotated.Secret) < 7 || rotated.Secret[:6] != "whsec_" || rotated.Secret == created.Secret {
		t.Fatalf("rotate %+v, %v", rotated, err)
	}
	for i, want := range []bool{true, false} {
		if removed, err := client.Webhooks.Delete(ctx, tenant, created.ID); err != nil || removed != want {
			t.Fatalf("delete #%d: %v, %v", i+1, removed, err)
		}
	}
	if got, err := client.Webhooks.Get(ctx, tenant, created.ID); err != nil || got != nil {
		t.Fatalf("get after delete %+v, %v", got, err)
	}
}

func TestC22WebhookEndpointsRefusedURLsAndOtherTenants(t *testing.T) {
	harness(t)
	tenant, _ := identity()
	ctx := context.Background()
	_, err := devPublisher(t).Webhooks.Create(ctx, tenant, NewWebhookEndpoint{URL: "ftp://hooks.example.com/x"})
	apiError(t, err, 422, "invalid_endpoint")

	service := newClient(t, jwtURL, WithToken(serviceToken(t, tenant)))
	_, err = service.Webhooks.Create(ctx, tenant+"-other", NewWebhookEndpoint{URL: "https://hooks.example.com/x"})
	apiError(t, err, 403, "forbidden_tenant")
}
