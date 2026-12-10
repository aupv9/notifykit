package notifykit

// Conformance C17–C20 (sdks/README.md): external delivery against the
// harness's servers, which have one webhook endpoint, "sdk-tests",
// subscribed to WEBHOOK_* notifications.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"reflect"
	"testing"
	"time"
)

// hooks lists what the harness's webhook endpoint received for a notification.
func hooks(t *testing.T, id string) []map[string]any {
	t.Helper()
	response, err := http.Get(control + "/hooks?id=" + url.QueryEscape(id))
	if err != nil {
		t.Fatalf("control /hooks: %v", err)
	}
	defer response.Body.Close()
	var received []map[string]any
	if err := json.NewDecoder(response.Body).Decode(&received); err != nil {
		t.Fatalf("control /hooks: %v", err)
	}
	return received
}

func TestC17SubscribedWebhookReceivesDurableNotifications(t *testing.T) {
	harness(t)
	tenant, user := identity()
	ctx := context.Background()
	publisher := devPublisher(t)
	payload := map[string]any{"n": float64(1), "text": "héllo ✓"}
	sent := mustPublish(t, publisher, PublishRequest{
		TenantID:     tenant,
		Target:       ToUser(user),
		EventType:    "WEBHOOK_TEST",
		DeliveryMode: Durable,
		Payload:      payload,
	})

	deadline := time.Now().Add(waitFor)
	var report *DeliveryReport
	for {
		var err error
		if report, err = publisher.DeliveryReport(ctx, tenant, sent.ID); err != nil {
			t.Fatal(err)
		}
		if report == nil {
			t.Fatal("the notification has no report")
		}
		settled := !report.Dispatching && len(report.Deliveries) > 0
		for _, d := range report.Deliveries {
			settled = settled && d.State != DeliveryPending
		}
		if settled {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("never delivered: %+v", report)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(report.Deliveries) != 1 {
		t.Fatalf("deliveries %+v", report.Deliveries)
	}
	delivery := report.Deliveries[0]
	if delivery.Channel != "webhook" || delivery.Destination != "sdk-tests" ||
		delivery.State != DeliveryDelivered || delivery.Attempts != 1 ||
		delivery.DeliveredAt.IsZero() || !delivery.NextAttemptAt.IsZero() {
		t.Fatalf("delivery %+v", delivery)
	}

	received := hooks(t, sent.ID)
	if len(received) != 1 {
		t.Fatalf("hooks %+v", received)
	}
	hook := received[0]
	body, _ := hook["body"].(map[string]any)
	if hook["signature_valid"] != true || hook["attempt"] != float64(1) || !reflect.DeepEqual(body["payload"], payload) {
		t.Fatalf("hook %+v", hook)
	}

	unsubscribed := mustPublish(t, publisher, durableTo(tenant, user, map[string]int{"n": 2}))
	none, err := publisher.DeliveryReport(ctx, tenant, unsubscribed.ID)
	if err != nil || none == nil || none.Dispatching || len(none.Deliveries) != 0 {
		t.Fatalf("an unsubscribed notification: %+v, %v", none, err)
	}
}

func TestC18Devices(t *testing.T) {
	harness(t)
	tenant, user := identity()
	ctx := context.Background()
	client := newClient(t, devURL, WithDevIdentity(tenant, user))
	fcm, apns := "fcm:"+user, "apns-"+user
	for _, device := range [][2]string{{"fcm", fcm}, {"apns", apns}} {
		if err := client.Devices.Register(ctx, device[0], device[1]); err != nil {
			t.Fatal(err)
		}
	}
	list := func() []string {
		t.Helper()
		devices, err := client.Devices.List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, d := range devices {
			if d.RegisteredAt.IsZero() {
				t.Fatalf("device %+v", d)
			}
			got = append(got, d.Platform+" "+d.Token)
		}
		return got
	}
	if got := list(); !reflect.DeepEqual(got, []string{"fcm " + fcm, "apns " + apns}) {
		t.Fatalf("devices %v", got)
	}
	if err := client.Devices.Register(ctx, "apns", apns); err != nil {
		t.Fatal(err)
	}
	if got := list(); len(got) != 2 {
		t.Fatalf("registering again is harmless: %v", got)
	}

	for attempt, want := range []bool{true, false} {
		removed, err := client.Devices.Unregister(ctx, "fcm", fcm)
		if err != nil || removed != want {
			t.Fatalf("unregister #%d: removed %v, err %v", attempt+1, removed, err)
		}
	}
	if got := list(); !reflect.DeepEqual(got, []string{"apns " + apns}) {
		t.Fatalf("devices %v", got)
	}
	apiError(t, client.Devices.Register(ctx, "sms", "x"), 422, "invalid_device")
}

func TestC19ChannelsNeedDurableAndAConfiguredChannel(t *testing.T) {
	harness(t)
	tenant, user := identity()
	push := &Channels{Push: &PushMessage{Title: "Hi", Body: "There"}}
	request := PublishRequest{TenantID: tenant, Target: ToUser(user), EventType: "ORDER_COMPLETED", Channels: push}
	_, err := devPublisher(t).Publish(context.Background(), request)
	apiError(t, err, 422, "invalid_notification")
	request.DeliveryMode = Durable
	_, err = devPublisher(t).Publish(context.Background(), request)
	apiError(t, err, 422, "channel_unavailable")
}

func TestC20DeliveryReportUnknownAndOtherTenant(t *testing.T) {
	harness(t)
	tenant, user := identity()
	ctx := context.Background()
	report, err := devPublisher(t).DeliveryReport(ctx, tenant, "01900000-0000-7000-8000-000000000000")
	if err != nil || report != nil {
		t.Fatalf("unknown: %+v, %v", report, err)
	}

	service := newClient(t, jwtURL, WithToken(serviceToken(t, tenant)))
	sent := mustPublish(t, service, durableTo(tenant, user, map[string]int{"n": 1}))
	if report, err := service.DeliveryReport(ctx, tenant, sent.ID); err != nil || report == nil {
		t.Fatalf("own tenant: %+v, %v", report, err)
	}
	_, err = service.DeliveryReport(ctx, tenant+"-other", sent.ID)
	apiError(t, err, 403, "forbidden_tenant")
}
