package notifykit

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const reauthenticateEvent = "notifykit.reauthenticate"

// SubscribeOptions configures [Client.Subscribe]. Every field is optional.
type SubscribeOptions struct {
	// Cursor resumes after a previous subscription's [Subscription.Cursor]:
	// durable notifications published since are delivered first. Empty
	// starts now.
	Cursor string
	// IdleTimeout replaces the connection when nothing arrives, not even a
	// heartbeat, for this long. Default 45 s: three of the server's
	// heartbeats.
	IdleTimeout time.Duration
	// InitialDelay is the first reconnect delay when the server didn't
	// suggest one. Default 1 s.
	InitialDelay time.Duration
	// MaxDelay is the longest reconnect delay. Default 30 s.
	MaxDelay time.Duration

	// OnOpen is called when a connection opens.
	OnOpen func(OpenInfo)
	// OnReconnecting is called when the connection ended or failed, before
	// waiting Delay for the next attempt.
	OnReconnecting func(ReconnectInfo)
	// OnClose is called once, last: with nil after Close or when the
	// context ends, or with the error reconnecting can't fix (401 after a
	// fresh token, 403, 404, …).
	OnClose func(error)
}

// OpenInfo describes a connection that opened.
type OpenInfo struct {
	// Position is where the stream starts: everything after it will be
	// delivered.
	Position string
	// ResumedFrom is the cursor this connection resumed after. Empty on a
	// fresh start, and after the server rejected the cursor: notifications
	// may have been missed then, so reload the inbox.
	ResumedFrom string
}

// ReconnectInfo describes why and when the subscription reconnects.
type ReconnectInfo struct {
	// Attempt counts reconnects since the last connection opened (1, 2, …).
	Attempt int
	Delay   time.Duration
	// Err is why the previous connection ended or failed.
	Err error
}

// Subscription is a live stream of the authenticated user's notifications
// over Server-Sent Events. It reconnects on its own (honouring the server's
// retry hint, then backing off exponentially) and resumes after the last
// cursor, so durable notifications are neither lost nor repeated; ephemeral
// ones sent while disconnected are lost. When the token expires, it asks
// the token provider for a fresh one and reconnects at once.
//
// Read notifications with [Subscription.Next]. Callbacks run on the
// subscription's goroutine, one at a time; they may call Close.
type Subscription struct {
	client       *Client
	options      SubscribeOptions
	ctx          context.Context
	cancel       context.CancelFunc
	deliveries   chan delivery
	stopped      chan struct{}
	idleTimeout  time.Duration
	initialDelay time.Duration
	maxDelay     time.Duration

	mu     sync.Mutex
	cursor string // what the caller has received
	err    error  // why it closed, if it failed

	// Owned by the subscription's goroutine.
	resume    string // the cursor to reconnect with
	retryHint time.Duration
	failures  int // consecutive attempts that never opened: drives the backoff
	attempts  int // reconnects since the last open
}

type delivery struct {
	notification Notification
	cursor       string
}

// Subscribe starts streaming the authenticated user's notifications. The
// subscription runs until Close, until ctx ends, or until an error that
// reconnecting can't fix.
func (c *Client) Subscribe(ctx context.Context, options SubscribeOptions) *Subscription {
	s := &Subscription{
		client:       c,
		options:      options,
		deliveries:   make(chan delivery),
		stopped:      make(chan struct{}),
		idleTimeout:  orDefault(options.IdleTimeout, 45*time.Second),
		initialDelay: orDefault(options.InitialDelay, time.Second),
		maxDelay:     orDefault(options.MaxDelay, 30*time.Second),
		cursor:       options.Cursor,
		resume:       options.Cursor,
	}
	s.ctx, s.cancel = context.WithCancel(ctx)
	go s.run()
	return s
}

func orDefault(value, fallback time.Duration) time.Duration {
	if value <= 0 {
		return fallback
	}
	return value
}

// Next blocks until the next notification, then returns it. After the
// subscription closes it returns the error that closed it, or [ErrClosed];
// when ctx ends first, ctx's error.
func (s *Subscription) Next(ctx context.Context) (Notification, error) {
	select {
	case d := <-s.deliveries:
		if s.ctx.Err() != nil {
			return Notification{}, s.closedErr() // nothing is delivered after Close
		}
		if d.cursor != "" {
			s.mu.Lock()
			s.cursor = d.cursor
			s.mu.Unlock()
		}
		return d.notification, nil
	case <-s.ctx.Done():
		return Notification{}, s.closedErr()
	case <-ctx.Done():
		return Notification{}, context.Cause(ctx)
	}
}

// Cursor is the last position received: the cursor of the last durable
// notification returned by Next, or the stream's starting position. Save
// it to resume later with SubscribeOptions.Cursor.
func (s *Subscription) Cursor() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cursor
}

// Close stops the subscription. It returns at once and is safe to call
// more than once, from any goroutine, including callbacks; Next returns
// nothing more. OnClose runs on the subscription's goroutine; wait for
// [Subscription.Done] to know it has.
func (s *Subscription) Close() {
	s.cancel()
}

// Done is closed once the subscription has stopped and OnClose has
// returned.
func (s *Subscription) Done() <-chan struct{} {
	return s.stopped
}

// Err is the error that closed the subscription, or nil.
func (s *Subscription) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *Subscription) closedErr() error {
	if err := s.Err(); err != nil {
		return err
	}
	return ErrClosed
}

func (s *Subscription) fail(err error) {
	s.mu.Lock()
	s.err = err
	s.mu.Unlock()
	s.cancel()
}

func (s *Subscription) closed() bool {
	return s.ctx.Err() != nil
}

type outcomeKind int

const (
	outcomeRetry          outcomeKind = iota // back off; opened if the connection had worked
	outcomeReauthenticate                    // fresh token, at once
	outcomeUnauthorized                      // 401
	outcomeCursorRejected                    // 400 invalid_last_event_id
	outcomeFatal                             // give up
	outcomeClosed                            // the caller closed it
)

type outcome struct {
	kind   outcomeKind
	err    error
	opened bool
}

func (s *Subscription) run() {
	defer func() {
		if s.options.OnClose != nil {
			s.options.OnClose(s.Err())
		}
		close(s.stopped)
	}()
	forceRefresh, rejectedOnce := false, false
	for !s.closed() {
		result := s.connect(forceRefresh)
		if s.closed() || result.kind == outcomeClosed {
			return
		}
		forceRefresh = false
		var delay time.Duration
		err := result.err
		switch result.kind {
		case outcomeFatal:
			s.fail(err)
			return
		case outcomeUnauthorized:
			// Once with a fresh token; twice in a row means it won't work.
			if rejectedOnce || s.client.provider == nil {
				s.fail(err)
				return
			}
			forceRefresh = true
		case outcomeReauthenticate:
			forceRefresh = true
			err = errors.New("notifykit: credentials expired; reconnecting with a fresh token")
		case outcomeCursorRejected:
			s.resume = ""
		case outcomeRetry:
			if result.opened {
				s.failures = 0
			}
			delay = s.backoff(s.failures)
			s.failures++
		}
		rejectedOnce = result.kind == outcomeUnauthorized
		s.attempts++
		if s.options.OnReconnecting != nil {
			s.options.OnReconnecting(ReconnectInfo{Attempt: s.attempts, Delay: delay, Err: err})
		}
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-s.ctx.Done():
				timer.Stop()
				return
			}
		}
	}
}

// connect runs one connection, from opening to its end.
func (s *Subscription) connect(forceRefresh bool) outcome {
	ctx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	header, err := s.client.headers(ctx, forceRefresh, "text/event-stream")
	if err != nil {
		if s.closed() {
			return outcome{kind: outcomeClosed}
		}
		return outcome{kind: outcomeRetry, err: err}
	}
	header.Set("Cache-Control", "no-cache")
	resumedFrom := s.resume
	if resumedFrom != "" {
		header.Set("Last-Event-ID", resumedFrom)
	}

	var idle atomic.Bool
	timer := time.AfterFunc(s.idleTimeout, func() {
		idle.Store(true)
		cancel()
	})
	defer timer.Stop()
	opened := false
	failed := func(err error) outcome {
		if s.closed() {
			return outcome{kind: outcomeClosed}
		}
		if idle.Load() {
			err = &ConnectionError{Op: "stream", Timeout: true, Err: fmt.Errorf("no data for %s", s.idleTimeout)}
		} else {
			err = &ConnectionError{Op: "stream", Err: err}
		}
		return outcome{kind: outcomeRetry, err: err, opened: opened}
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, s.client.url("/v1/stream", nil), nil)
	if err != nil {
		return outcome{kind: outcomeFatal, err: err}
	}
	request.Header = header
	response, err := s.client.http.Do(request)
	if err != nil {
		return failed(err)
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode > 299 {
		apiErr := readAPIError(response)
		switch {
		case apiErr.Status == http.StatusUnauthorized:
			return outcome{kind: outcomeUnauthorized, err: apiErr}
		case apiErr.Status == http.StatusBadRequest && apiErr.Code == "invalid_last_event_id":
			return outcome{kind: outcomeCursorRejected, err: apiErr}
		case apiErr.Retryable():
			return outcome{kind: outcomeRetry, err: apiErr}
		}
		return outcome{kind: outcomeFatal, err: apiErr}
	}
	if contentType := response.Header.Get("Content-Type"); !strings.Contains(contentType, "text/event-stream") {
		err := &ConnectionError{Op: "stream", Err: fmt.Errorf("expected an event stream, got %q", contentType)}
		return outcome{kind: outcomeRetry, err: err}
	}

	var ended *outcome // set by a frame that ends this connection
	end := func(o outcome) bool {
		ended = &o
		return false
	}
	handle := func(frame sseFrame) bool {
		if frame.hasRetry {
			s.retryHint = time.Duration(frame.retry) * time.Millisecond
		}
		var notification *Notification
		if frame.hasData && frame.event != reauthenticateEvent {
			n, err := decodeNotification([]byte(frame.data))
			if err != nil {
				return end(outcome{
					kind:   outcomeRetry,
					err:    &ProtocolError{Msg: "undecodable notification", Err: err},
					opened: opened,
				})
			}
			notification = &n
		}
		if notification == nil && frame.id != "" {
			// The starting position (or another frame without a
			// notification): nothing to hand over, the cursor moves now.
			s.resume = frame.id
			s.mu.Lock()
			s.cursor = frame.id
			s.mu.Unlock()
		}
		if !opened {
			opened = true
			s.failures, s.attempts = 0, 0
			if s.options.OnOpen != nil {
				position := frame.id
				if position == "" {
					position = s.resume
				}
				s.options.OnOpen(OpenInfo{Position: position, ResumedFrom: resumedFrom})
			}
			if s.closed() {
				return end(outcome{kind: outcomeClosed})
			}
		}
		if frame.hasData && frame.event == reauthenticateEvent {
			return end(outcome{kind: outcomeReauthenticate})
		}
		if notification == nil {
			return true
		}
		// Hand over; a slow reader is not a silent connection.
		timer.Stop()
		select {
		case s.deliveries <- delivery{notification: *notification, cursor: frame.id}:
			if frame.id != "" {
				s.resume = frame.id
			}
		case <-s.ctx.Done():
			return end(outcome{kind: outcomeClosed})
		}
		timer.Reset(s.idleTimeout)
		return true
	}

	parser := newSSEParser()
	buffer := make([]byte, 32<<10)
	for {
		n, err := response.Body.Read(buffer)
		if n > 0 {
			timer.Reset(s.idleTimeout)
			if !parser.push(buffer[:n], handle) {
				return *ended
			}
		}
		if s.closed() {
			return outcome{kind: outcomeClosed}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return outcome{
					kind:   outcomeRetry,
					err:    &ConnectionError{Op: "stream", Err: errors.New("the server ended the stream")},
					opened: opened,
				}
			}
			return failed(err)
		}
	}
}

// backoff is equal jitter around an exponential ceiling, from the server's
// retry hint.
func (s *Subscription) backoff(failures int) time.Duration {
	base := s.retryHint
	if base <= 0 {
		base = s.initialDelay
	}
	ceiling := s.maxDelay
	if shifted := base << min(failures, 20); shifted > 0 && shifted < ceiling {
		ceiling = shifted
	}
	return ceiling/2 + rand.N(ceiling/2+1)
}
