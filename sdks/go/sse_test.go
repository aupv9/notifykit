package notifykit

import (
	"reflect"
	"strings"
	"testing"
)

// What NotifyKit sends: position, heartbeat, a durable and an ephemeral
// notification, expiry.
var sseStream = strings.Join([]string{
	"retry: 1234",
	"id: 100",
	"",
	":heartbeat",
	"",
	"event: ORDER_COMPLETED",
	`data: {"id":"a","cursor":"101","type":"ORDER_COMPLETED","created_at":"2026-01-01T00:00:00Z","payload":{"text":"héllo ✓ 🎉"}}`,
	"id: 101",
	"",
	"event: TYPING",
	`data: {"id":"b","type":"TYPING","created_at":"2026-01-01T00:00:01Z","payload":null}`,
	"",
	"event: notifykit.reauthenticate",
	`data: {"reason":"token_expired"}`,
	"",
	"",
}, "\n")

var sseExpected = []sseFrame{
	{retry: 1234, hasRetry: true, id: "100", hasID: true},
	{
		event: "ORDER_COMPLETED", hasEvent: true,
		data: `{"id":"a","cursor":"101","type":"ORDER_COMPLETED","created_at":"2026-01-01T00:00:00Z","payload":{"text":"héllo ✓ 🎉"}}`, hasData: true,
		id: "101", hasID: true,
	},
	{event: "TYPING", hasEvent: true, data: `{"id":"b","type":"TYPING","created_at":"2026-01-01T00:00:01Z","payload":null}`, hasData: true},
	{event: "notifykit.reauthenticate", hasEvent: true, data: `{"reason":"token_expired"}`, hasData: true},
}

func parseSSE(chunks ...string) []sseFrame {
	var frames []sseFrame
	parser := newSSEParser()
	for _, chunk := range chunks {
		parser.push([]byte(chunk), func(frame sseFrame) bool {
			frames = append(frames, frame)
			return true
		})
	}
	return frames
}

func TestSSEWholeStream(t *testing.T) {
	if got := parseSSE(sseStream); !reflect.DeepEqual(got, sseExpected) {
		t.Fatalf("got %+v", got)
	}
}

// Every byte position, so chunks also split UTF-8 sequences and CRLF.
func TestSSESplitAnywhereInEveryLineEnding(t *testing.T) {
	for _, ending := range []string{"\n", "\r\n", "\r"} {
		text := strings.ReplaceAll(sseStream, "\n", ending)
		for at := 0; at <= len(text); at++ {
			if got := parseSSE(text[:at], text[at:]); !reflect.DeepEqual(got, sseExpected) {
				t.Fatalf("%q split at %d: got %+v", ending, at, got)
			}
		}
		bytewise := make([]string, len(text))
		for i := 0; i < len(text); i++ {
			bytewise[i] = text[i : i+1]
		}
		if got := parseSSE(bytewise...); !reflect.DeepEqual(got, sseExpected) {
			t.Fatalf("%q one byte at a time: got %+v", ending, got)
		}
	}
}

func TestSSEMultiLineDataAndBareFields(t *testing.T) {
	got := parseSSE("data:one\ndata: two\ndata\n\n")
	want := []sseFrame{{data: "one\ntwo\n", hasData: true}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v", got)
	}
	got = parseSSE("event\ndata: x\n\n")
	want = []sseFrame{{hasEvent: true, data: "x", hasData: true}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v", got)
	}
}

func TestSSEIgnoresWhatTheSpecIgnores(t *testing.T) {
	got := parseSSE("\xEF\xBB\xBFdata: bom\n\n", "foo: bar\nretry: soon\nretry: -1\nid: a\x00b\n\n", ": only a comment\n\n")
	want := []sseFrame{{data: "bom", hasData: true}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v", got)
	}
}

func TestSSEUnfinishedFrameIsNotDispatched(t *testing.T) {
	got := parseSSE("data: complete\n\ndata: cut off\n")
	want := []sseFrame{{data: "complete", hasData: true}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v", got)
	}
}
