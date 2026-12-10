package notifykit

// Subscription behaviour against a scripted SSE server, for what the real
// server can't be made to do on demand.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// sseServer streams a position frame and then `notifications` durable
// notifications on every connection, and keeps it open.
func sseServer(t *testing.T, notifications int) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var connections atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connections.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "retry: 50\nid: 10\n\n")
		for n := 1; n <= notifications; n++ {
			fmt.Fprintf(w, "event: X\ndata: {\"id\":\"n%d\",\"cursor\":\"%d\",\"type\":\"X\",\"created_at\":\"2026-01-01T00:00:00Z\",\"payload\":%d}\nid: %d\n\n",
				n, 10+n, n, 10+n)
		}
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(server.Close)
	return server, &connections
}

func waitDone(t *testing.T, s *Subscription) {
	t.Helper()
	select {
	case <-s.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("subscription did not stop")
	}
}

// Close, then Next: ErrClosed, even with a notification waiting to be
// handed over.
func TestNothingIsDeliveredAfterClose(t *testing.T) {
	server, _ := sseServer(t, 1)
	client := newClient(t, server.URL)
	for trial := range 30 {
		opened := make(chan struct{})
		s := client.Subscribe(context.Background(), SubscribeOptions{
			OnOpen: func(OpenInfo) { close(opened) },
		})
		<-opened
		time.Sleep(5 * time.Millisecond) // the notification is now waiting in the hand-over
		s.Close()
		if n, err := s.Next(context.Background()); !errors.Is(err, ErrClosed) {
			t.Fatalf("trial %d: Next after Close returned %+v, %v", trial, n, err)
		}
		waitDone(t, s)
	}
}

func TestCursorFollowsWhatNextReturned(t *testing.T) {
	server, _ := sseServer(t, 2)
	client := newClient(t, server.URL)
	s := client.Subscribe(context.Background(), SubscribeOptions{})
	defer s.Close()
	for want := 1; want <= 2; want++ {
		n, err := s.Next(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if n.ID != fmt.Sprintf("n%d", want) || s.Cursor() != fmt.Sprintf("%d", 10+want) {
			t.Fatalf("got %s with cursor %s", n.ID, s.Cursor())
		}
	}
}

func TestCloseFromACallbackAndContextEnd(t *testing.T) {
	server, _ := sseServer(t, 0)
	client := newClient(t, server.URL)

	var s *Subscription
	closes := make(chan error, 2)
	ready := make(chan struct{})
	s = client.Subscribe(context.Background(), SubscribeOptions{
		OnOpen:  func(OpenInfo) { <-ready; s.Close() },
		OnClose: func(err error) { closes <- err },
	})
	close(ready)
	waitDone(t, s)
	if err := <-closes; err != nil {
		t.Fatalf("OnClose(%v) after Close", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	s = client.Subscribe(ctx, SubscribeOptions{OnClose: func(err error) { closes <- err }})
	cancel()
	waitDone(t, s)
	if err := <-closes; err != nil || s.Err() != nil {
		t.Fatalf("OnClose(%v), Err %v after the context ended", err, s.Err())
	}
}

func TestForbiddenIsFinalAndNonStreamsAreRetried(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprint(w, "<html>captive portal</html>")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(403)
		fmt.Fprint(w, `{"error":"forbidden","message":"no"}`)
	}))
	defer server.Close()
	client := newClient(t, server.URL)
	var reconnects []ReconnectInfo
	s := client.Subscribe(context.Background(), SubscribeOptions{
		InitialDelay:   10 * time.Millisecond,
		OnReconnecting: func(info ReconnectInfo) { reconnects = append(reconnects, info) },
	})
	waitDone(t, s)
	apiErr := &APIError{}
	if !errors.As(s.Err(), &apiErr) || apiErr.Status != 403 {
		t.Fatalf("closed with %v", s.Err())
	}
	var connErr *ConnectionError
	if len(reconnects) != 1 || !errors.As(reconnects[0].Err, &connErr) {
		t.Fatalf("reconnects %+v: the HTML answer should have been retried once", reconnects)
	}
	if _, err := s.Next(context.Background()); err != s.Err() {
		t.Fatalf("Next after a fatal close: %v", err)
	}
}

// A caller slow to call Next is not a silent connection: the idle timeout
// must not fire while a notification waits to be handed over.
func TestSlowReaderIsNotIdle(t *testing.T) {
	var connections atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connections.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "id: 10\n\n")
		for n := 1; n <= 2; n++ {
			fmt.Fprintf(w, "event: X\ndata: {\"id\":\"n%d\",\"cursor\":\"%d\",\"type\":\"X\",\"created_at\":\"2026-01-01T00:00:00Z\",\"payload\":null}\nid: %d\n\n", n, 10+n, 10+n)
		}
		w.(http.Flusher).Flush()
		heartbeat := time.NewTicker(30 * time.Millisecond)
		defer heartbeat.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-heartbeat.C:
				fmt.Fprint(w, ":heartbeat\n\n")
				w.(http.Flusher).Flush()
			}
		}
	}))
	defer server.Close()
	var reconnects atomic.Int32
	s := newClient(t, server.URL).Subscribe(context.Background(), SubscribeOptions{
		IdleTimeout:    100 * time.Millisecond,
		OnReconnecting: func(ReconnectInfo) { reconnects.Add(1) },
	})
	defer s.Close()
	for n := 1; n <= 2; n++ {
		time.Sleep(300 * time.Millisecond) // three idle timeouts
		if _, err := s.Next(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(200 * time.Millisecond) // the reader is back on the connection
	if reconnects.Load() != 0 || connections.Load() != 1 {
		t.Fatalf("%d reconnects, %d connections: the slow reader was taken for a dead connection",
			reconnects.Load(), connections.Load())
	}
}
