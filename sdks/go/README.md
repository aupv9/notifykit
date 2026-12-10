# NotifyKit Go client

Go client for a [NotifyKit](../../README.md) server: publish notifications
from a service, and stream a user's notifications live and read their inbox.
Standard library only; Go ≥ 1.23.

```sh
go get github.com/notifykit/notifykit/sdks/go
```

```go
import notifykit "github.com/notifykit/notifykit/sdks/go"
```

## Publish

```go
client, err := notifykit.New("https://notify.example.com",
	notifykit.WithToken(os.Getenv("NOTIFYKIT_SERVICE_TOKEN"))) // scope notifykit:publish

receipt, err := client.Publish(ctx, notifykit.PublishRequest{
	TenantID:       "acme",
	Target:         notifykit.ToUser("alice"), // or ToUsers(...), ToBroadcast()
	EventType:      "ORDER_COMPLETED",
	DeliveryMode:   notifykit.Durable,
	IdempotencyKey: "order-SO123-completed",
	Payload:        map[string]any{"orderId": "SO123"}, // or a json.RawMessage, sent as is
})
// receipt.ID, receipt.Cursor, receipt.Duplicate
```

`DeliveryMode` defaults to `Ephemeral`: delivered to whoever is connected,
never stored. `Durable` notifications are stored before `Publish` returns,
replayed to clients that reconnect, and kept in each recipient's inbox.

## Stream

```go
client, err := notifykit.New("https://notify.example.com",
	notifykit.WithTokenProvider(func(ctx context.Context, forceRefresh bool) (string, error) {
		return tokens.Get(ctx, forceRefresh) // the user's token, cached
	}))

subscription := client.Subscribe(ctx, notifykit.SubscribeOptions{
	Cursor: savedCursor, // resume where a previous run stopped; "" starts now
	OnOpen: func(info notifykit.OpenInfo) {
		// No info.ResumedFrom although you passed a cursor: the server
		// didn't recognise it, and notifications may have been missed.
	},
	OnReconnecting: func(info notifykit.ReconnectInfo) {}, // info.Attempt, info.Delay, info.Err
	OnClose:        func(err error) {},                    // nil after Close, or why it gave up
})
defer subscription.Close()

for {
	notification, err := subscription.Next(ctx)
	if err != nil {
		break // notifykit.ErrClosed, the fatal error, or ctx's
	}
	handle(notification.Type, notification.Payload) // Payload is a json.RawMessage
	save(subscription.Cursor())
}
```

The subscription keeps itself connected on its own goroutine:

* **Resumes without gaps or repeats.** It tracks the cursor of the last
  durable notification `Next` returned (or the stream's starting position,
  so even a drop before the first notification loses nothing) and
  reconnects with it. Durable notifications missed meanwhile are replayed
  first. Ephemeral ones sent while disconnected are lost; that is what
  ephemeral means.
* **Reconnects with backoff.** The first retry waits the delay the server
  suggests (1–5 s by default, randomised so clients dropped together don't
  return together), then doubles up to 30 s (`InitialDelay`, `MaxDelay`).
* **Notices dead connections.** The server sends a heartbeat every 15 s;
  with nothing for `IdleTimeout` (45 s) the connection is replaced. Time
  spent waiting for you to call `Next` doesn't count.
* **Renews credentials.** When the token expires the server ends the stream;
  the subscription calls the provider with `forceRefresh` and reconnects at
  once. A token rejected twice in a row ends the subscription with the
  `*APIError` (401).
* **Backpressure.** `Next` hands notifications over one at a time; while you
  don't call it, the stream isn't read. If you fall far behind, the server
  drops the connection and the subscription catches up from its cursor.

`Close` returns at once and is safe from any goroutine, including the
callbacks; `Next` returns nothing more after it. `Done()` is closed once the
subscription has stopped and `OnClose` has run. Cancelling the context
passed to `Subscribe` closes it too.

Callbacks run on the subscription's goroutine, one at a time. A panic in one
is not recovered.

## Inbox

```go
page, err := client.Inbox.List(ctx, notifykit.ListOptions{Limit: 20, Unread: true})
for _, item := range page.Items {
	fmt.Println(item.Type, item.Read)
}
older, err := client.Inbox.List(ctx, notifykit.ListOptions{Before: page.NextBefore})

count, err := client.Inbox.UnreadCount(ctx)
err = client.Inbox.MarkRead(ctx, item.ID)                 // *APIError 404 if it isn't in this inbox
through, err := client.Inbox.MarkAllRead(ctx)             // the cursor it marked through
through, err = client.Inbox.MarkReadThrough(ctx, item.Cursor)
```

## External delivery

Durable notifications can also go out by push and email. Webhooks are
configured on the server, or registered by tenants themselves
([below](#webhook-endpoints)).

```go
receipt, err := client.Publish(ctx, notifykit.PublishRequest{
	TenantID:     "acme",
	Target:       notifykit.ToUser("alice"),
	EventType:    "ORDER_COMPLETED",
	DeliveryMode: notifykit.Durable, // channels need durable
	Channels: &notifykit.Channels{
		Push: &notifykit.PushMessage{Title: "Order completed", Body: "SO123 is on its way",
			Data: map[string]string{"order_id": "SO123"}},
		Email: &notifykit.EmailMessage{To: []string{"alice@example.com"},
			Subject: "Order completed", HTML: "<p>SO123 is on its way.</p>"},
	},
})

// Later: what became of it (nil if the tenant has no such notification).
report, err := client.DeliveryReport(ctx, "acme", receipt.ID)
for _, d := range report.Deliveries {
	fmt.Println(d.Channel, d.Destination, d.State, d.Attempts, d.LastError)
}
```

With a user's token, an app (or a backend acting for it) manages the
user's push devices:

```go
err := client.Devices.Register(ctx, "fcm", fcmToken)          // again whenever the token changes
removed, err := client.Devices.Unregister(ctx, "fcm", fcmToken) // false if it wasn't registered
devices, err := client.Devices.List(ctx)                        // oldest first
```

A server without the requested channel answers `*APIError` 422
`channel_unavailable`; one without any channel answers device calls with 501
`not_enabled`. Push tokens come back masked in delivery reports.

### Webhook endpoints

With a service token, a tenant manages its own webhook endpoints (the
server needs `channels.tenant_webhooks.enabled`). Durable notifications
whose type matches `EventTypes` are POSTed to them, signed per Standard
Webhooks with the endpoint's secret.

```go
endpoint, err := client.Webhooks.Create(ctx, "acme", notifykit.NewWebhookEndpoint{
	URL:        "https://hooks.example.com/notifykit",
	EventTypes: []string{"ORDER_*"}, // empty: every type
})
saveSecret(endpoint.Secret) // whsec_…: shown only now and on rotation

endpoints, err := client.Webhooks.List(ctx, "acme")         // no secrets
got, err := client.Webhooks.Get(ctx, "acme", endpoint.ID)   // nil if gone
off := false
updated, err := client.Webhooks.Update(ctx, "acme", endpoint.ID,
	notifykit.WebhookEndpointUpdate{Enabled: &off}) // nil fields stay as they are
rotated, err := client.Webhooks.RotateSecret(ctx, "acme", endpoint.ID, time.Hour) // 0: a day
removed, err := client.Webhooks.Delete(ctx, "acme", endpoint.ID) // false if gone
```

The server refuses URLs its policy doesn't allow (`*APIError` 422
`invalid_endpoint`: plain HTTP or private addresses by default) and more
endpoints than its limit (409 `limit_reached`). `Create` and `RotateSecret`
aren't retried, since a repeat would create a second endpoint or secret;
the other calls are. During the rotation's grace period, deliveries carry a
signature for each secret.

## Errors and retries

| Error | When |
|---|---|
| `*APIError` | The server answered with an error: `Status`, `Code` (`invalid_notification`, `forbidden_tenant`, `unauthorized`, `not_found`, …), `Message`. |
| `*ConnectionError` | No answer: network failure or timeout (`Timeout` set; `WithTimeout`, default 10 s per attempt). |
| `*ProtocolError` | An answer the client can't understand. |

All three implement `notifykit.Error`; use `errors.As`. When the caller's
context ends, its error (`context.Cause`) is returned and nothing is
retried.

Requests that are safe to repeat are retried up to `WithMaxRetries` (2)
times on `*ConnectionError`, 408, 429 and 5xx, with exponential backoff or
the server's `Retry-After`: inbox calls, and durable publishes. A durable
publish without an `IdempotencyKey` gets a random one, so a retry after a
lost answer can't deliver it twice (the retry may then report
`Duplicate`). Ephemeral publishes are never retried. A 401 with a token
provider asks it once more with `forceRefresh` before giving up.

## Authentication

* **JWT mode:** `WithToken` or `WithTokenProvider`. Publishing needs a
  service token with scope `notifykit:publish` (its tenant) or
  `notifykit:publish:any-tenant`; streams and inboxes need the user's token.
  A provider is called before every request and connection, so it should
  return a cached token while valid.
* **Dev mode** (local development only): `WithDevIdentity("acme", "alice")`.

The token is sent as `Authorization: Bearer`, never in the URL. With
`WithHTTPClient`, leave `http.Client.Timeout` unset: it would cut streams.

## Development

```sh
go vet ./... && go test -race ./...                              # unit tests; conformance tests skip
python3 ../harness/run.py -- go test -race -count=1 ./...        # everything, against real servers
```

The conformance tests are the scenario list in [`../README.md`](../README.md),
shared by every SDK.
