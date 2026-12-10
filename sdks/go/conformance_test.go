package notifykit

// The shared conformance scenarios (sdks/README.md) against real servers.
// Run through the harness, which starts them:
//
//	python3 ../harness/run.py -- go test -race -count=1 ./...

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

const waitFor = 10 * time.Second

var (
	devURL  = os.Getenv("NOTIFYKIT_TEST_URL")
	jwtURL  = os.Getenv("NOTIFYKIT_TEST_JWT_URL")
	control = os.Getenv("NOTIFYKIT_TEST_CONTROL")
)

func harness(t *testing.T) {
	t.Helper()
	if devURL == "" || jwtURL == "" || control == "" {
		t.Skip("needs the harness: python3 ../harness/run.py -- go test ./...")
	}
	t.Parallel()
}

// ---------------------------------------------------------------- helpers

func controlCall(t *testing.T, method, path string, body any) map[string]any {
	t.Helper()
	var payload []byte
	if body != nil {
		payload, _ = json.Marshal(body)
	}
	request, _ := http.NewRequest(method, control+path, bytes.NewReader(payload))
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("control %s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	if response.StatusCode/100 != 2 {
		t.Fatalf("control %s %s: %d", method, path, response.StatusCode)
	}
	var answer map[string]any
	_ = json.NewDecoder(response.Body).Decode(&answer)
	return answer
}

func mint(t *testing.T, claims map[string]any) string {
	t.Helper()
	return controlCall(t, http.MethodPost, "/token", claims)["token"].(string)
}

// tokens is a token provider minting tokens with claims; it runs on the
// subscription's goroutine, so it reports failures instead of failing t.
func tokens(claims map[string]any, calls *[]bool, mu *sync.Mutex) TokenProvider {
	return func(ctx context.Context, forceRefresh bool) (string, error) {
		if calls != nil {
			mu.Lock()
			*calls = append(*calls, forceRefresh)
			mu.Unlock()
		}
		payload, _ := json.Marshal(claims)
		request, _ := http.NewRequestWithContext(ctx, http.MethodPost, control+"/token", bytes.NewReader(payload))
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return "", err
		}
		defer response.Body.Close()
		var answer struct{ Token string }
		if err := json.NewDecoder(response.Body).Decode(&answer); err != nil {
			return "", err
		}
		return answer.Token, nil
	}
}

type proxy struct {
	t   *testing.T
	id  string
	url string
}

func newProxy(t *testing.T, upstream string) *proxy {
	answer := controlCall(t, http.MethodPost, "/proxies", map[string]any{"upstream": upstream})
	p := &proxy{t: t, id: answer["id"].(string), url: answer["url"].(string)}
	t.Cleanup(func() {
		request, _ := http.NewRequest(http.MethodDelete, control+"/proxies/"+p.id, nil)
		if response, err := http.DefaultClient.Do(request); err == nil {
			response.Body.Close()
		}
	})
	return p
}

func (p *proxy) cut()    { controlCall(p.t, http.MethodPost, "/proxies/"+p.id+"/cut", nil) }
func (p *proxy) freeze() { controlCall(p.t, http.MethodPost, "/proxies/"+p.id+"/freeze", nil) }
func (p *proxy) total() int {
	return int(controlCall(p.t, http.MethodGet, "/proxies/"+p.id, nil)["total"].(float64))
}

// identity is a fresh tenant and user, so tests can't see each other's
// notifications.
func identity() (tenant, user string) {
	suffix := fmt.Sprintf("%08x", rand.Uint32())
	return "t-" + suffix, "u-" + suffix
}

func devPublisher(t *testing.T) *Client { return newClient(t, devURL) }

func durableTo(tenant, user string, payload any) PublishRequest {
	return PublishRequest{
		TenantID:     tenant,
		Target:       ToUser(user),
		EventType:    "ORDER_COMPLETED",
		DeliveryMode: Durable,
		Payload:      payload,
	}
}

func mustPublish(t *testing.T, client *Client, request PublishRequest) *Receipt {
	t.Helper()
	receipt, err := client.Publish(context.Background(), request)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	return receipt
}

// recorder records everything a subscription reports.
type recorder struct {
	t            *testing.T
	subscription *Subscription

	mu            sync.Mutex
	notifications []Notification
	opens         []OpenInfo
	reconnects    []ReconnectInfo
	closes        []error
}

func record(t *testing.T, client *Client, options SubscribeOptions) *recorder {
	r := &recorder{t: t}
	options.OnOpen = func(info OpenInfo) { r.mu.Lock(); r.opens = append(r.opens, info); r.mu.Unlock() }
	options.OnReconnecting = func(info ReconnectInfo) {
		r.mu.Lock()
		r.reconnects = append(r.reconnects, info)
		r.mu.Unlock()
	}
	options.OnClose = func(err error) { r.mu.Lock(); r.closes = append(r.closes, err); r.mu.Unlock() }
	r.subscription = client.Subscribe(context.Background(), options)
	t.Cleanup(r.subscription.Close)
	go func() {
		for {
			notification, err := r.subscription.Next(context.Background())
			if err != nil {
				return
			}
			r.mu.Lock()
			r.notifications = append(r.notifications, notification)
			r.mu.Unlock()
		}
	}()
	return r
}

func (r *recorder) until(what string, done func() bool) {
	r.t.Helper()
	deadline := time.Now().Add(waitFor)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		ok := done()
		r.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.t.Fatalf("timed out waiting for %s; payloads %s, opens %+v, reconnects %v, closes %v",
		what, r.payloadsLocked(), r.opens, r.reconnects, r.closes)
}

func (r *recorder) opened(count int) {
	r.t.Helper()
	r.until(fmt.Sprintf("%d open(s)", count), func() bool { return len(r.opens) >= count })
}

func (r *recorder) received(count int) {
	r.t.Helper()
	r.until(fmt.Sprintf("%d notification(s)", count), func() bool { return len(r.notifications) >= count })
}

func (r *recorder) payloadsLocked() string {
	var parts []string
	for _, n := range r.notifications {
		parts = append(parts, string(n.Payload))
	}
	return "[" + strings.Join(parts, ",") + "]"
}

func (r *recorder) payloads() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.payloadsLocked()
}

func (r *recorder) snapshot() ([]Notification, []OpenInfo, []ReconnectInfo, []error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Notification(nil), r.notifications...), append([]OpenInfo(nil), r.opens...),
		append([]ReconnectInfo(nil), r.reconnects...), append([]error(nil), r.closes...)
}

// atLeast fails (instead of panicking on an index) when a recording is short.
func atLeast[T any](t *testing.T, what string, items []T, count int) {
	t.Helper()
	if len(items) < count {
		t.Fatalf("want at least %d %s, got %+v", count, what, items)
	}
}

func apiError(t *testing.T, err error, status int, code string) {
	t.Helper()
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != status || apiErr.Code != code {
		t.Fatalf("want API error %d %s, got %v", status, code, err)
	}
}

// ---------------------------------------------------------------- publish

func TestC1DurableReceiptAndDuplicate(t *testing.T) {
	harness(t)
	tenant, user := identity()
	request := durableTo(tenant, user, map[string]int{"n": 1})
	request.IdempotencyKey = "order-1"
	first := mustPublish(t, devPublisher(t), request)
	if first.ID == "" || first.Cursor == "" || first.Duplicate {
		t.Fatalf("first %+v", first)
	}
	request.Payload = map[string]int{"n": 2}
	again := mustPublish(t, devPublisher(t), request)
	if *again != (Receipt{ID: first.ID, Cursor: first.Cursor, Duplicate: true}) {
		t.Fatalf("again %+v, first %+v", again, first)
	}
}

func TestC2EphemeralHasNoCursor(t *testing.T) {
	harness(t)
	tenant, _ := identity()
	receipt := mustPublish(t, devPublisher(t), PublishRequest{TenantID: tenant, Target: ToBroadcast(), EventType: "TYPING"})
	if receipt.ID == "" || receipt.Cursor != "" || receipt.Duplicate {
		t.Fatalf("receipt %+v", receipt)
	}
}

func TestC3InvalidNotificationIs422(t *testing.T) {
	harness(t)
	tenant, user := identity()
	_, err := devPublisher(t).Publish(context.Background(), PublishRequest{TenantID: tenant, Target: ToUser(user), EventType: ""})
	apiError(t, err, 422, "invalid_notification")
}

// ---------------------------------------------------------------- streams

func TestC4LiveNotificationsInOrderPayloadIntact(t *testing.T) {
	harness(t)
	tenant, user := identity()
	r := record(t, newClient(t, devURL, WithDevIdentity(tenant, user)), SubscribeOptions{})
	r.opened(1)

	payload := json.RawMessage(`{"text":"héllo \"quoted\" ✓ 🎉\n","n":12345678901,"f":1.5,"nested":{"list":[1,null,true]}}`)
	receipt := mustPublish(t, devPublisher(t), durableTo(tenant, user, payload))
	mustPublish(t, devPublisher(t), PublishRequest{
		TenantID: tenant, Target: ToUsers(user, "someone-else"), EventType: "TYPING",
		Payload: map[string]bool{"typing": true},
	})
	r.received(2)

	notifications, _, _, _ := r.snapshot()
	first, second := notifications[0], notifications[1]
	if first.ID != receipt.ID || first.Cursor != receipt.Cursor || first.Type != "ORDER_COMPLETED" {
		t.Fatalf("first %+v, receipt %+v", first, receipt)
	}
	var got, want any
	_ = json.Unmarshal(first.Payload, &got)
	_ = json.Unmarshal(payload, &want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("payload %s, want %s", first.Payload, payload)
	}
	if age := time.Since(first.CreatedAt); age < -time.Minute || age > time.Minute {
		t.Fatalf("created_at %v", first.CreatedAt)
	}
	if second.Type != "TYPING" || second.Cursor != "" {
		t.Fatalf("second %+v", second)
	}
	if cursor := r.subscription.Cursor(); cursor != receipt.Cursor {
		t.Fatalf("cursor %q, want the durable one's %q: ephemeral notifications don't move it", cursor, receipt.Cursor)
	}
}

func TestC5ResumeAfterSavedCursor(t *testing.T) {
	harness(t)
	tenant, user := identity()
	client := newClient(t, devURL, WithDevIdentity(tenant, user))

	// Saved before any notification: the stream's starting position.
	first := record(t, client, SubscribeOptions{})
	first.opened(1)
	position := first.subscription.Cursor()
	_, opens, _, _ := first.snapshot()
	if position == "" || opens[0].Position != position {
		t.Fatalf("position %q, opens %+v", position, opens)
	}
	first.subscription.Close()

	mustPublish(t, devPublisher(t), durableTo(tenant, user, map[string]int{"n": 1}))
	second := record(t, client, SubscribeOptions{Cursor: position})
	second.received(1)
	if _, opens, _, _ := second.snapshot(); opens[0].ResumedFrom != position {
		t.Fatalf("resumedFrom %q, want %q", opens[0].ResumedFrom, position)
	}
	if got := second.payloads(); got != `[{"n":1}]` {
		t.Fatalf("payloads %s", got)
	}
	saved := second.subscription.Cursor()
	second.subscription.Close()

	mustPublish(t, devPublisher(t), durableTo(tenant, user, map[string]int{"n": 2}))
	mustPublish(t, devPublisher(t), durableTo(tenant, user, map[string]int{"n": 3}))
	third := record(t, client, SubscribeOptions{Cursor: saved})
	third.received(2)
	time.Sleep(300 * time.Millisecond)
	if got := third.payloads(); got != `[{"n":2},{"n":3}]` {
		t.Fatalf("payloads %s, want exactly what was missed", got)
	}
}

func TestC6ReconnectAndReplayAfterDrop(t *testing.T) {
	harness(t)
	tenant, user := identity()
	link := newProxy(t, "dev")
	r := record(t, newClient(t, link.url, WithDevIdentity(tenant, user)), SubscribeOptions{})
	r.opened(1)
	mustPublish(t, devPublisher(t), durableTo(tenant, user, map[string]int{"n": 1}))
	r.received(1)

	link.cut()
	mustPublish(t, devPublisher(t), durableTo(tenant, user, map[string]int{"n": 2}))
	r.opened(2)
	mustPublish(t, devPublisher(t), durableTo(tenant, user, map[string]int{"n": 3}))
	r.received(3)
	time.Sleep(300 * time.Millisecond)

	if got := r.payloads(); got != `[{"n":1},{"n":2},{"n":3}]` {
		t.Fatalf("payloads %s", got)
	}
	notifications, opens, reconnects, _ := r.snapshot()
	atLeast(t, "opens", opens, 2)
	var connErr *ConnectionError
	if len(reconnects) == 0 || !errors.As(reconnects[0].Err, &connErr) {
		t.Fatalf("reconnects %+v", reconnects)
	}
	if opens[1].ResumedFrom != notifications[0].Cursor {
		t.Fatalf("resumed from %q, want %q", opens[1].ResumedFrom, notifications[0].Cursor)
	}
	if total := link.total(); total < 2 {
		t.Fatalf("%d connections through the proxy", total)
	}
}

func TestC7SilentConnectionDetectedByIdleTimeout(t *testing.T) {
	harness(t)
	tenant, user := identity()
	link := newProxy(t, "dev")
	// The harness's servers send a heartbeat every second.
	r := record(t, newClient(t, link.url, WithDevIdentity(tenant, user)), SubscribeOptions{IdleTimeout: 2500 * time.Millisecond})
	r.opened(1)

	link.freeze()
	mustPublish(t, devPublisher(t), durableTo(tenant, user, map[string]int{"n": 1}))
	r.received(1)

	_, opens, reconnects, _ := r.snapshot()
	if len(opens) != 2 {
		t.Fatalf("opens %+v", opens)
	}
	atLeast(t, "reconnects", reconnects, 1)
	var connErr *ConnectionError
	if !errors.As(reconnects[0].Err, &connErr) || !connErr.Timeout || !strings.Contains(connErr.Error(), "no data for 2.5s") {
		t.Fatalf("reconnect error %v", reconnects[0].Err)
	}
}

func TestC8RejectedCursorRestartsFromNow(t *testing.T) {
	harness(t)
	tenant, user := identity()
	r := record(t, newClient(t, devURL, WithDevIdentity(tenant, user)), SubscribeOptions{Cursor: "not-a-cursor"})
	r.opened(1)
	_, opens, reconnects, _ := r.snapshot()
	atLeast(t, "reconnects", reconnects, 1)
	apiError(t, reconnects[0].Err, 400, "invalid_last_event_id")
	if opens[0].ResumedFrom != "" {
		t.Fatalf("resumedFrom %q", opens[0].ResumedFrom)
	}
	mustPublish(t, devPublisher(t), durableTo(tenant, user, map[string]int{"n": 1}))
	r.received(1)
}

func TestC9CloseStopsDeliveryAndReportsOnce(t *testing.T) {
	harness(t)
	tenant, user := identity()
	r := record(t, newClient(t, devURL, WithDevIdentity(tenant, user)), SubscribeOptions{})
	r.opened(1)
	r.subscription.Close()
	r.subscription.Close()
	mustPublish(t, devPublisher(t), durableTo(tenant, user, map[string]int{"n": 1}))
	select {
	case <-r.subscription.Done():
	case <-time.After(waitFor):
		t.Fatal("not done after Close")
	}
	time.Sleep(300 * time.Millisecond)
	notifications, _, _, closes := r.snapshot()
	if len(notifications) != 0 || len(closes) != 1 || closes[0] != nil {
		t.Fatalf("notifications %+v, closes %v", notifications, closes)
	}
	if _, err := r.subscription.Next(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("Next after Close: %v", err)
	}
}

// ---------------------------------------------------------------- inbox

func TestC10Inbox(t *testing.T) {
	harness(t)
	tenant, user := identity()
	ctx := context.Background()
	client := newClient(t, devURL, WithDevIdentity(tenant, user))
	var receipts []*Receipt
	for n := 1; n <= 3; n++ {
		receipts = append(receipts, mustPublish(t, devPublisher(t), durableTo(tenant, user, map[string]int{"n": n})))
	}
	mustPublish(t, devPublisher(t), PublishRequest{TenantID: tenant, Target: ToUser(user), EventType: "TYPING"}) // not stored

	ids := func(page *InboxPage) []string {
		var ids []string
		for _, item := range page.Items {
			ids = append(ids, item.ID)
		}
		return ids
	}
	page, err := client.Inbox.List(ctx, ListOptions{Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ids(page), []string{receipts[2].ID, receipts[1].ID}) || page.NextBefore == "" ||
		string(page.Items[0].Payload) != `{"n":3}` || page.Items[0].Read {
		t.Fatalf("first page %+v", page)
	}
	last, err := client.Inbox.List(ctx, ListOptions{Limit: 2, Before: page.NextBefore})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ids(last), []string{receipts[0].ID}) || last.NextBefore != "" {
		t.Fatalf("last page %+v", last)
	}
	unread := func(want int) {
		t.Helper()
		if count, err := client.Inbox.UnreadCount(ctx); err != nil || count != want {
			t.Fatalf("unread %d (err %v), want %d", count, err, want)
		}
	}
	unread(3)

	for range 2 { // idempotent
		if err := client.Inbox.MarkRead(ctx, receipts[0].ID); err != nil {
			t.Fatal(err)
		}
	}
	unread(2)
	unreadPage, err := client.Inbox.List(ctx, ListOptions{Unread: true})
	if err != nil || !reflect.DeepEqual(ids(unreadPage), []string{receipts[2].ID, receipts[1].ID}) {
		t.Fatalf("unread page %+v, err %v", unreadPage, err)
	}
	apiError(t, client.Inbox.MarkRead(ctx, "01900000-0000-7000-8000-000000000000"), 404, "not_found")

	if through, err := client.Inbox.MarkReadThrough(ctx, receipts[1].Cursor); err != nil || through != receipts[1].Cursor {
		t.Fatalf("through %q, err %v", through, err)
	}
	unread(1)
	// "Everything so far": the store's head. With the memory store, cursors
	// are one sequence across tenants, so while other tests publish in
	// parallel the head may be another tenant's cursor, past receipts[2].
	if through, err := client.Inbox.MarkAllRead(ctx); err != nil || through == "" {
		t.Fatalf("through %q, err %v", through, err)
	}
	unread(0)
}

// ---------------------------------------------------------------- JWT

func serviceToken(t *testing.T, tenant string) string {
	return mint(t, map[string]any{"sub": "billing-service", "tenant_id": tenant, "scope": "notifykit:publish"})
}

func TestC11PublishingNeedsAServiceTokenForTheTenant(t *testing.T) {
	harness(t)
	tenant, user := identity()
	client := newClient(t, jwtURL, WithToken(serviceToken(t, tenant)))
	if receipt := mustPublish(t, client, durableTo(tenant, user, map[string]int{"n": 1})); receipt.Duplicate {
		t.Fatalf("receipt %+v", receipt)
	}
	_, err := client.Publish(context.Background(), durableTo(tenant+"-other", user, nil))
	apiError(t, err, 403, "forbidden_tenant")
	_, err = newClient(t, jwtURL).Publish(context.Background(), durableTo(tenant, user, nil))
	apiError(t, err, 401, "unauthorized")
}

func TestC12StreamsAndInboxesWithAUserToken(t *testing.T) {
	harness(t)
	tenant, user := identity()
	userClient := newClient(t, jwtURL, WithTokenProvider(tokens(map[string]any{"sub": user, "tenant_id": tenant}, nil, nil)))
	r := record(t, userClient, SubscribeOptions{})
	r.opened(1)
	mustPublish(t, newClient(t, jwtURL, WithToken(serviceToken(t, tenant))), durableTo(tenant, user, map[string]int{"n": 1}))
	r.received(1)
	page, err := userClient.Inbox.List(context.Background(), ListOptions{})
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("inbox %+v, err %v", page, err)
	}
}

func TestC13ExpiringTokenReplacedStreamResumesWithoutGaps(t *testing.T) {
	harness(t)
	tenant, user := identity()
	var mu sync.Mutex
	var calls []bool
	userClient := newClient(t, jwtURL, WithTokenProvider(
		tokens(map[string]any{"sub": user, "tenant_id": tenant, "ttl_secs": 2}, &calls, &mu)))
	r := record(t, userClient, SubscribeOptions{})
	r.opened(1)
	sender := newClient(t, jwtURL, WithToken(serviceToken(t, tenant)))
	mustPublish(t, sender, durableTo(tenant, user, map[string]int{"n": 1}))
	r.received(1)

	// The server ends the stream at expiry; the client gets a new token.
	r.opened(2)
	mustPublish(t, sender, durableTo(tenant, user, map[string]int{"n": 2}))
	r.received(2)
	time.Sleep(300 * time.Millisecond)

	if got := r.payloads(); got != `[{"n":1},{"n":2}]` {
		t.Fatalf("payloads %s", got)
	}
	notifications, opens, reconnects, _ := r.snapshot()
	atLeast(t, "opens", opens, 2)
	atLeast(t, "reconnects", reconnects, 1)
	if opens[1].ResumedFrom != notifications[0].Cursor {
		t.Fatalf("resumed from %q, want %q", opens[1].ResumedFrom, notifications[0].Cursor)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) < 2 || !reflect.DeepEqual(calls[:2], []bool{false, true}) {
		t.Fatalf("provider calls %v", calls)
	}
	if !strings.Contains(reconnects[0].Err.Error(), "expired") {
		t.Fatalf("reconnect error %v", reconnects[0].Err)
	}
}

func TestC14TokenAlwaysRejectedEndsTheSubscription(t *testing.T) {
	harness(t)
	var mu sync.Mutex
	var calls []bool
	client := newClient(t, jwtURL, WithTokenProvider(func(_ context.Context, forceRefresh bool) (string, error) {
		mu.Lock()
		calls = append(calls, forceRefresh)
		mu.Unlock()
		return "not-a-jwt", nil
	}))
	r := record(t, client, SubscribeOptions{})
	r.until("close", func() bool { return len(r.closes) > 0 })
	_, opens, _, closes := r.snapshot()
	apiError(t, closes[0], 401, "unauthorized")
	if len(opens) != 0 {
		t.Fatalf("opened %+v", opens)
	}
	if err := r.subscription.Err(); err != closes[0] {
		t.Fatalf("Err() = %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(calls, []bool{false, true}) {
		t.Fatalf("provider calls %v, want one fresh-token retry", calls)
	}
}

func TestC15RejectedTokenOnARequestRetriedOnceFresh(t *testing.T) {
	harness(t)
	tenant, user := identity()
	var calls []bool
	client := newClient(t, jwtURL, WithTokenProvider(func(_ context.Context, forceRefresh bool) (string, error) {
		calls = append(calls, forceRefresh)
		if forceRefresh {
			return mint(t, map[string]any{"sub": user, "tenant_id": tenant}), nil
		}
		return "stale", nil
	}))
	if count, err := client.Inbox.UnreadCount(context.Background()); err != nil || count != 0 {
		t.Fatalf("count %d, err %v", count, err)
	}
	if !reflect.DeepEqual(calls, []bool{false, true}) {
		t.Fatalf("provider calls %v", calls)
	}
}
