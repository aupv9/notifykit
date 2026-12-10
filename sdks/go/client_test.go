package notifykit

// Request semantics against a scripted HTTP server: what is retried, with
// which idempotency key, and how errors surface.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

type seenRequest struct {
	method string
	url    string
	header http.Header
	body   map[string]any
	raw    string
}

type scriptedServer struct {
	url  string
	mu   sync.Mutex
	seen []seenRequest
}

func (s *scriptedServer) requests() []seenRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]seenRequest(nil), s.seen...)
}

// scripted answers requests with replies in turn (the last one repeats) and
// records them.
func scripted(t *testing.T, replies ...http.HandlerFunc) *scriptedServer {
	t.Helper()
	server := &scriptedServer{}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &body); err != nil {
				t.Errorf("request body is not JSON: %s", raw)
			}
		}
		server.mu.Lock()
		server.seen = append(server.seen, seenRequest{r.Method, r.URL.RequestURI(), r.Header.Clone(), body, string(raw)})
		count := len(server.seen)
		server.mu.Unlock()
		replies[min(count, len(replies))-1](w, r)
	}))
	t.Cleanup(ts.Close)
	server.url = ts.URL
	return server
}

func reply(status int, body string, headers ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		for i := 0; i+1 < len(headers); i += 2 {
			w.Header().Set(headers[i], headers[i+1])
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

var (
	accepted    = reply(202, `{"id":"n1","cursor":"7","duplicate":false}`)
	unavailable = reply(503, `{"error":"unavailable","message":"temporarily unable to accept notifications"}`)
	// hang never answers (until the client gives up).
	hang http.HandlerFunc = func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }
)

func durableRequest() PublishRequest {
	return PublishRequest{
		TenantID:     "acme",
		Target:       ToUser("alice"),
		EventType:    "ORDER_COMPLETED",
		DeliveryMode: Durable,
		Payload:      map[string]any{"orderId": "SO123"},
	}
}

func newClient(t *testing.T, baseURL string, options ...Option) *Client {
	t.Helper()
	client, err := New(baseURL, options...)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

var uuidV4 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func TestDurableRetriedOn503WithOneGeneratedKey(t *testing.T) {
	server := scripted(t, unavailable, unavailable, accepted)
	client := newClient(t, server.url, WithMaxRetries(2))
	receipt, err := client.Publish(context.Background(), durableRequest())
	if err != nil {
		t.Fatal(err)
	}
	if *receipt != (Receipt{ID: "n1", Cursor: "7"}) {
		t.Fatalf("receipt %+v", receipt)
	}
	seen := server.requests()
	if len(seen) != 3 {
		t.Fatalf("%d attempts, want 3", len(seen))
	}
	key, _ := seen[0].body["idempotency_key"].(string)
	if !uuidV4.MatchString(key) {
		t.Fatalf("generated key %q is not a UUIDv4", key)
	}
	for _, request := range seen {
		if request.body["idempotency_key"] != key {
			t.Fatalf("keys differ between attempts: %v", request.body["idempotency_key"])
		}
	}
	want := map[string]any{
		"tenant_id":       "acme",
		"target":          map[string]any{"type": "user", "id": "alice"},
		"event_type":      "ORDER_COMPLETED",
		"delivery_mode":   "durable",
		"idempotency_key": key,
		"payload":         map[string]any{"orderId": "SO123"},
	}
	if !reflect.DeepEqual(seen[0].body, want) {
		t.Fatalf("body %v", seen[0].body)
	}
}

func TestCallersKeyKeptAndRetriesStopAtMaxRetries(t *testing.T) {
	server := scripted(t, unavailable)
	client := newClient(t, server.url, WithMaxRetries(1))
	request := durableRequest()
	request.IdempotencyKey = "order-SO123"
	_, err := client.Publish(context.Background(), request)

	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 503 || apiErr.Code != "unavailable" {
		t.Fatalf("err %v", err)
	}
	seen := server.requests()
	if len(seen) != 2 {
		t.Fatalf("%d attempts, want 2", len(seen))
	}
	for _, request := range seen {
		if request.body["idempotency_key"] != "order-SO123" {
			t.Fatalf("key %v", request.body["idempotency_key"])
		}
	}
}

func TestEphemeralNeverRetriedNoKey(t *testing.T) {
	server := scripted(t, unavailable, accepted)
	client := newClient(t, server.url)
	_, err := client.Publish(context.Background(), PublishRequest{TenantID: "acme", Target: ToBroadcast(), EventType: "TYPING"})

	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 503 {
		t.Fatalf("err %v", err)
	}
	seen := server.requests()
	if len(seen) != 1 {
		t.Fatalf("%d attempts, want 1", len(seen))
	}
	want := map[string]any{
		"tenant_id":     "acme",
		"target":        map[string]any{"type": "broadcast"},
		"event_type":    "TYPING",
		"delivery_mode": "ephemeral",
		"payload":       nil,
	}
	if !reflect.DeepEqual(seen[0].body, want) {
		t.Fatalf("body %v", seen[0].body)
	}
}

func TestRawPayloadAndTargetsEncodeAsIs(t *testing.T) {
	server := scripted(t, accepted)
	client := newClient(t, server.url)
	_, err := client.Publish(context.Background(), PublishRequest{
		TenantID:  "acme",
		Target:    ToUsers("a", "b"),
		EventType: "X",
		Payload:   json.RawMessage(`{"big": 12345678901234567890}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	body := server.requests()[0].body
	if !reflect.DeepEqual(body["target"], map[string]any{"type": "users", "ids": []any{"a", "b"}}) {
		t.Fatalf("target %v", body["target"])
	}
	if raw := server.requests()[0].raw; !strings.Contains(raw, `"payload":{"big":12345678901234567890}`) {
		t.Fatalf("payload not passed through: %s", raw)
	}

	if _, err := client.Publish(context.Background(), PublishRequest{TenantID: "acme", EventType: "X"}); err == nil ||
		!strings.Contains(err.Error(), "empty Target") {
		t.Fatalf("a zero Target must be refused before sending, got %v", err)
	}
	if len(server.requests()) != 1 {
		t.Fatal("the invalid request was sent")
	}
}

func TestRefusedNotificationNotRetried(t *testing.T) {
	server := scripted(t, reply(422, `{"error":"invalid_notification","message":"event_type is empty"}`))
	client := newClient(t, server.url)
	_, err := client.Publish(context.Background(), durableRequest())

	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("err %v", err)
	}
	if apiErr.Status != 422 || apiErr.Code != "invalid_notification" || apiErr.Retryable() ||
		!strings.Contains(apiErr.Error(), "event_type is empty") {
		t.Fatalf("err %+v", apiErr)
	}
	var nkErr Error
	if !errors.As(err, &nkErr) {
		t.Fatal("APIError is a notifykit.Error")
	}
	if len(server.requests()) != 1 {
		t.Fatal("retried")
	}
}

func TestRetryAfterHonoured(t *testing.T) {
	server := scripted(t, reply(429, `{"error":"busy","message":"slow down"}`, "Retry-After", "0.3"), accepted)
	client := newClient(t, server.url)
	started := time.Now()
	if _, err := client.Publish(context.Background(), durableRequest()); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed < 280*time.Millisecond {
		t.Fatalf("retried after %s, before Retry-After", elapsed)
	}
}

func TestProxyHTMLErrorIsAPIError(t *testing.T) {
	server := scripted(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(502)
		_, _ = io.WriteString(w, "<html>Bad Gateway</html>")
	})
	client := newClient(t, server.url, WithMaxRetries(0))
	_, err := client.Publish(context.Background(), durableRequest())
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 502 || apiErr.Code != "http_502" {
		t.Fatalf("err %v", err)
	}
}

func TestNoAnswerIsConnectionErrorAfterRetries(t *testing.T) {
	server := scripted(t, hang)
	client := newClient(t, server.url, WithTimeout(100*time.Millisecond), WithMaxRetries(1))
	_, err := client.Publish(context.Background(), durableRequest())
	var connErr *ConnectionError
	if !errors.As(err, &connErr) || !connErr.Timeout || !strings.Contains(err.Error(), "timed out after 100ms") {
		t.Fatalf("err %v", err)
	}
	if n := len(server.requests()); n != 2 {
		t.Fatalf("%d attempts, want 2", n)
	}

	refused := newClient(t, "http://127.0.0.1:1", WithMaxRetries(0))
	if _, err := refused.Publish(context.Background(), durableRequest()); !errors.As(err, &connErr) || connErr.Timeout {
		t.Fatalf("refused connection: %v", err)
	}
}

func TestCallerCancellationWinsAndIsNotRetried(t *testing.T) {
	server := scripted(t, hang)
	client := newClient(t, server.url)
	gaveUp := errors.New("user gave up")
	ctx, cancel := context.WithCancelCause(context.Background())
	time.AfterFunc(50*time.Millisecond, func() { cancel(gaveUp) })
	_, err := client.Publish(ctx, durableRequest())
	if !errors.Is(err, gaveUp) {
		t.Fatalf("err %v", err)
	}
	if n := len(server.requests()); n != 1 {
		t.Fatalf("%d attempts, want 1", n)
	}
}

func TestRejectedTokenReplacedOnce(t *testing.T) {
	server := scripted(t, reply(401, `{"error":"unauthorized","message":"expired"}`), reply(200, `{"unread":3}`))
	var calls []bool
	client := newClient(t, server.url, WithTokenProvider(func(_ context.Context, forceRefresh bool) (string, error) {
		calls = append(calls, forceRefresh)
		if forceRefresh {
			return "fresh", nil
		}
		return "stale", nil
	}))
	count, err := client.Inbox.UnreadCount(context.Background())
	if err != nil || count != 3 {
		t.Fatalf("count %d, err %v", count, err)
	}
	if !reflect.DeepEqual(calls, []bool{false, true}) {
		t.Fatalf("provider calls %v", calls)
	}
	seen := server.requests()
	if seen[0].header.Get("Authorization") != "Bearer stale" || seen[1].header.Get("Authorization") != "Bearer fresh" {
		t.Fatalf("authorization %q, %q", seen[0].header.Get("Authorization"), seen[1].header.Get("Authorization"))
	}
}

func TestStaticTokenRejectedIsFinal(t *testing.T) {
	server := scripted(t, reply(401, `{"error":"unauthorized","message":"expired"}`))
	client := newClient(t, server.url, WithToken("static"))
	_, err := client.Inbox.UnreadCount(context.Background())
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 401 {
		t.Fatalf("err %v", err)
	}
	if len(server.requests()) != 1 {
		t.Fatal("retried a static token")
	}
}

func TestDevIdentityAndCustomHeaders(t *testing.T) {
	server := scripted(t, reply(200, `{"unread":0}`))
	client := newClient(t, server.url+"/", WithDevIdentity("acme", "alice"), WithHeader("X-Request-Source", "tests"))
	if _, err := client.Inbox.UnreadCount(context.Background()); err != nil {
		t.Fatal(err)
	}
	seen := server.requests()[0]
	if seen.url != "/v1/inbox/unread-count" {
		t.Fatalf("url %s", seen.url)
	}
	for name, want := range map[string]string{
		"X-Notifykit-Tenant": "acme",
		"X-Notifykit-User":   "alice",
		"X-Request-Source":   "tests",
		"Authorization":      "",
	} {
		if got := seen.header.Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
}

func TestInboxQueryDecodingAndEncoding(t *testing.T) {
	server := scripted(t,
		reply(200, `{"items":[{"id":"n2","cursor":"9","type":"ORDER_COMPLETED","created_at":"2026-12-01T10:00:00.123456Z","payload":{"orderId":"SO1"},"read":false}],"next_before":"9"}`),
		func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) },
		reply(200, `{"read_through":"9"}`),
	)
	client := newClient(t, server.url)
	ctx := context.Background()

	page, err := client.Inbox.List(ctx, ListOptions{Before: "12", Limit: 1, Unread: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := server.requests()[0].url; got != "/v1/inbox?before=12&limit=1&unread=true" {
		t.Fatalf("url %s", got)
	}
	want := &InboxPage{
		Items: []InboxItem{{
			Notification: Notification{
				ID:        "n2",
				Cursor:    "9",
				Type:      "ORDER_COMPLETED",
				CreatedAt: time.Date(2026, 12, 1, 10, 0, 0, 123456000, time.UTC),
				Payload:   json.RawMessage(`{"orderId":"SO1"}`),
			},
			Read: false,
		}},
		NextBefore: "9",
	}
	if !reflect.DeepEqual(page, want) {
		t.Fatalf("page %+v", page)
	}

	if err := client.Inbox.MarkRead(ctx, "a/b c"); err != nil {
		t.Fatal(err)
	}
	if seen := server.requests()[1]; seen.url != "/v1/inbox/a%2Fb%20c/read" || seen.method != "POST" {
		t.Fatalf("%s %s", seen.method, seen.url)
	}

	through, err := client.Inbox.MarkReadThrough(ctx, "9")
	if err != nil || through != "9" {
		t.Fatalf("through %q, err %v", through, err)
	}
	if body := server.requests()[2].body; !reflect.DeepEqual(body, map[string]any{"through": "9"}) {
		t.Fatalf("body %v", body)
	}
}

func TestNewRejectsBadBaseURLs(t *testing.T) {
	for _, bad := range []string{"", "notify.example.com", "ftp://x", "http://"} {
		if _, err := New(bad); err == nil {
			t.Errorf("New(%q) accepted", bad)
		}
	}
}
