package notifykit

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Version is the SDK version, sent in the User-Agent header.
const Version = "0.1.0"

const (
	defaultTimeout    = 10 * time.Second
	defaultMaxRetries = 2
	retryBase         = 500 * time.Millisecond
	retryMax          = 8 * time.Second
)

// TokenProvider returns a bearer token. It is called before every request
// and every stream connection, so it should return a cached token while it
// is valid. forceRefresh is set after the server rejected or expired the
// previous one.
type TokenProvider func(ctx context.Context, forceRefresh bool) (string, error)

// Option configures a [Client].
type Option func(*Client)

// WithToken sends a fixed bearer token: a service token for publishing, or
// a user token for inboxes and streams.
func WithToken(token string) Option {
	return func(c *Client) { c.token, c.provider = token, nil }
}

// WithTokenProvider asks provider for the bearer token before every request
// and stream connection.
func WithTokenProvider(provider TokenProvider) Option {
	return func(c *Client) { c.provider, c.token = provider, "" }
}

// WithDevIdentity claims an identity from a server in dev auth mode, which
// trusts it blindly. It never works against a server in JWT mode.
func WithDevIdentity(tenantID, userID string) Option {
	return func(c *Client) { c.devTenant, c.devUser = tenantID, userID }
}

// WithHTTPClient sends requests through client. It must not set
// http.Client.Timeout, which would cut streams; use [WithTimeout].
func WithHTTPClient(client *http.Client) Option {
	return func(c *Client) { c.http = client }
}

// WithHeader adds a header to every request.
func WithHeader(name, value string) Option {
	return func(c *Client) { c.header.Add(name, value) }
}

// WithTimeout limits each request attempt (default 10 s). Streams use
// [SubscribeOptions.IdleTimeout] instead.
func WithTimeout(timeout time.Duration) Option {
	return func(c *Client) { c.timeout = timeout }
}

// WithMaxRetries sets how many times a request that is safe to repeat is
// retried (default 2).
func WithMaxRetries(retries int) Option {
	return func(c *Client) { c.maxRetries = max(retries, 0) }
}

// Client talks to a NotifyKit server. It is safe for concurrent use.
//
//	client, err := notifykit.New("https://notify.example.com", notifykit.WithToken(serviceToken))
//	receipt, err := client.Publish(ctx, notifykit.PublishRequest{
//		TenantID:     "acme",
//		Target:       notifykit.ToUser("alice"),
//		EventType:    "ORDER_COMPLETED",
//		DeliveryMode: notifykit.Durable,
//		Payload:      map[string]any{"orderId": "SO123"},
//	})
type Client struct {
	// Inbox is the authenticated user's inbox (needs a user token).
	Inbox *Inbox
	// Devices are the authenticated user's push devices (needs a user token).
	Devices *Devices
	// Webhooks are tenants' own webhook endpoints (needs a service token).
	Webhooks *Webhooks

	baseURL    string
	token      string
	provider   TokenProvider
	devTenant  string
	devUser    string
	header     http.Header
	http       *http.Client
	timeout    time.Duration
	maxRetries int
}

// New makes a client for the server at baseURL (without /v1), e.g.
// https://notify.example.com.
func New(baseURL string, options ...Option) (*Client, error) {
	parsed, err := url.Parse(baseURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("notifykit: base URL %q must be http(s)://host[/path]", baseURL)
	}
	c := &Client{
		baseURL:    strings.TrimRight(baseURL, "/"),
		header:     http.Header{},
		http:       &http.Client{},
		timeout:    defaultTimeout,
		maxRetries: defaultMaxRetries,
	}
	for _, option := range options {
		option(c)
	}
	c.Inbox = &Inbox{client: c}
	c.Devices = &Devices{client: c}
	c.Webhooks = &Webhooks{client: c}
	return c, nil
}

// Publish accepts a notification. Durable notifications are retried on
// connection errors, 408, 429 and 5xx (with the same idempotency key, so at
// most one is delivered); ephemeral ones are never retried.
func (c *Client) Publish(ctx context.Context, request PublishRequest) (*Receipt, error) {
	mode := request.DeliveryMode
	if mode == "" {
		mode = Ephemeral
	}
	key := request.IdempotencyKey
	if key == "" && mode == Durable {
		key = randomUUID()
	}
	body, err := json.Marshal(publishBody{
		TenantID:       request.TenantID,
		Target:         request.Target,
		EventType:      request.EventType,
		DeliveryMode:   mode,
		IdempotencyKey: key,
		Payload:        request.Payload,
		Channels:       request.Channels,
	})
	if err != nil {
		return nil, fmt.Errorf("notifykit: encoding the notification: %w", err)
	}
	var receipt Receipt
	err = c.call(ctx, call{
		method:     http.MethodPost,
		path:       "/v1/notifications",
		body:       body,
		idempotent: mode == Durable,
		decode: func(data []byte) error {
			var wire struct {
				ID        *string `json:"id"`
				Cursor    string  `json:"cursor"`
				Duplicate *bool   `json:"duplicate"`
			}
			if err := json.Unmarshal(data, &wire); err != nil {
				return err
			}
			if wire.ID == nil || wire.Duplicate == nil {
				return errors.New("missing id or duplicate")
			}
			receipt = Receipt{ID: *wire.ID, Cursor: wire.Cursor, Duplicate: *wire.Duplicate}
			return nil
		},
	})
	if err != nil {
		return nil, err
	}
	return &receipt, nil
}

type call struct {
	method string
	path   string
	query  url.Values
	body   []byte
	// idempotent requests are safe to send twice.
	idempotent bool
	// decode reads a 2xx body; nil ignores it.
	decode func([]byte) error
	// notFound, when set, makes a 404 a success: it is called instead of
	// decode.
	notFound func()
}

func (c *Client) url(path string, query url.Values) string {
	if len(query) == 0 {
		return c.baseURL + path
	}
	return c.baseURL + path + "?" + query.Encode()
}

// headers for a request: defaults, the caller's, then credentials.
func (c *Client) headers(ctx context.Context, forceRefresh bool, accept string) (http.Header, error) {
	header := http.Header{}
	header.Set("Accept", accept)
	header.Set("User-Agent", "notifykit-go/"+Version)
	for name, values := range c.header {
		header[name] = append([]string(nil), values...)
	}
	token := c.token
	if c.provider != nil {
		var err error
		if token, err = c.provider(ctx, forceRefresh); err != nil {
			return nil, fmt.Errorf("notifykit: token provider: %w", err)
		}
	}
	if token != "" {
		header.Set("Authorization", "Bearer "+token)
	}
	if c.devTenant != "" || c.devUser != "" {
		header.Set("X-Notifykit-Tenant", c.devTenant)
		header.Set("X-Notifykit-User", c.devUser)
	}
	return header, nil
}

// call sends a request, retrying what is safe to retry.
func (c *Client) call(ctx context.Context, call call) error {
	op := call.method + " " + call.path
	attempt := 0
	forceRefresh, refreshed := false, false
	for {
		header, err := c.headers(ctx, forceRefresh, "application/json")
		if err != nil {
			return err
		}
		if call.body != nil {
			header.Set("Content-Type", "application/json")
		}
		failure, retryAfter, err := c.attempt(ctx, call, op, header)
		if failure == nil {
			return err // success, or a final error
		}
		var apiErr *APIError
		if errors.As(failure, &apiErr) && apiErr.Status == http.StatusUnauthorized && c.provider != nil && !refreshed {
			refreshed, forceRefresh = true, true
			continue
		}
		retryable := apiErr == nil || apiErr.Retryable() // otherwise a ConnectionError
		if !call.idempotent || !retryable || attempt >= c.maxRetries {
			return failure
		}
		delay := retryAfter
		if delay < 0 {
			delay = backoff(attempt)
		}
		if err := sleep(ctx, delay); err != nil {
			return err
		}
		attempt++
	}
}

// attempt sends one request. A non-nil failure may be retried (retryAfter
// < 0 when the server didn't say when); otherwise err is the final result.
func (c *Client) attempt(ctx context.Context, call call, op string, header http.Header) (failure error, retryAfter time.Duration, err error) {
	attemptCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var body io.Reader
	if call.body != nil {
		body = bytes.NewReader(call.body)
	}
	request, err := http.NewRequestWithContext(attemptCtx, call.method, c.url(call.path, call.query), body)
	if err != nil {
		return nil, 0, fmt.Errorf("notifykit: %s: %w", op, err)
	}
	request.Header = header

	noAnswer := func(err error) (error, time.Duration, error) {
		if ctx.Err() != nil {
			return nil, 0, context.Cause(ctx) // the caller gave up
		}
		if errors.Is(attemptCtx.Err(), context.DeadlineExceeded) {
			return &ConnectionError{Op: op, Timeout: true, Err: fmt.Errorf("timed out after %s", c.timeout)}, -1, nil
		}
		return &ConnectionError{Op: op, Err: err}, -1, nil
	}
	response, err := c.http.Do(request)
	if err != nil {
		return noAnswer(err)
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusNotFound && call.notFound != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 64<<10))
		call.notFound()
		return nil, 0, nil
	}
	if response.StatusCode < 200 || response.StatusCode > 299 {
		delay, ok := parseRetryAfter(response.Header.Get("Retry-After"))
		if !ok {
			delay = -1
		}
		return readAPIError(response), delay, nil
	}
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return noAnswer(err)
	}
	if call.decode != nil {
		if err := call.decode(data); err != nil {
			return nil, 0, &ProtocolError{Msg: fmt.Sprintf("unexpected answer to %s: %.200s", op, data), Err: err}
		}
	}
	return nil, 0, nil
}

// backoff is exponential from 500 ms to 8 s, with equal jitter (half fixed,
// half random).
func backoff(attempt int) time.Duration {
	ceiling := min(retryMax, retryBase<<min(attempt, 16))
	return ceiling/2 + rand.N(ceiling/2+1)
}

func sleep(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// randomUUID is an RFC 4122 version 4 UUID.
func randomUUID() string {
	var b [16]byte
	_, _ = crand.Read(b[:]) // fails only on a system without a randomness source
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
