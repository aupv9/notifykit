import assert from "node:assert/strict";
import { describe, test } from "node:test";

import { type SseFrame, SseParser } from "../src/sse.ts";

/** What NotifyKit sends: position, heartbeat, a durable and an ephemeral notification, expiry. */
const STREAM = [
  "retry: 1234",
  "id: 100",
  "",
  ":heartbeat",
  "",
  "event: ORDER_COMPLETED",
  'data: {"id":"a","cursor":"101","type":"ORDER_COMPLETED","created_at":"2026-01-01T00:00:00Z","payload":{"text":"héllo ✓ 🎉"}}',
  "id: 101",
  "",
  "event: TYPING",
  'data: {"id":"b","type":"TYPING","created_at":"2026-01-01T00:00:01Z","payload":null}',
  "",
  "event: notifykit.reauthenticate",
  'data: {"reason":"token_expired"}',
  "",
  "",
].join("\n");

const EXPECTED: SseFrame[] = [
  { retry: 1234, id: "100" },
  {
    event: "ORDER_COMPLETED",
    data: '{"id":"a","cursor":"101","type":"ORDER_COMPLETED","created_at":"2026-01-01T00:00:00Z","payload":{"text":"héllo ✓ 🎉"}}',
    id: "101",
  },
  { event: "TYPING", data: '{"id":"b","type":"TYPING","created_at":"2026-01-01T00:00:01Z","payload":null}' },
  { event: "notifykit.reauthenticate", data: '{"reason":"token_expired"}' },
];

function parse(chunks: string[]): SseFrame[] {
  const frames: SseFrame[] = [];
  const parser = new SseParser((frame) => frames.push(frame));
  for (const chunk of chunks) parser.push(chunk);
  return frames;
}

describe("SseParser", () => {
  test("whole stream", () => {
    assert.deepEqual(parse([STREAM]), EXPECTED);
  });

  test("split at every position, in every line ending", () => {
    for (const ending of ["\n", "\r\n", "\r"]) {
      const text = STREAM.replaceAll("\n", ending);
      for (let at = 0; at <= text.length; at++) {
        assert.deepEqual(parse([text.slice(0, at), text.slice(at)]), EXPECTED, `${JSON.stringify(ending)} at ${at}`);
      }
      assert.deepEqual(parse([...text]), EXPECTED, `${JSON.stringify(ending)} one char at a time`);
    }
  });

  test("multi-line data, no space after the colon, bare field names", () => {
    assert.deepEqual(parse(["data:one\ndata: two\ndata\n\n"]), [{ data: "one\ntwo\n" }]);
    assert.deepEqual(parse(["event\ndata: x\n\n"]), [{ event: "", data: "x" }]);
  });

  test("ignores what the spec ignores", () => {
    assert.deepEqual(
      parse(["﻿data: bom\n\n", "foo: bar\nretry: soon\nid: a\0b\n\n", ": only a comment\n\n"]),
      [{ data: "bom" }],
    );
  });

  test("an unfinished frame at the end is not dispatched", () => {
    assert.deepEqual(parse(["data: complete\n\ndata: cut off\n"]), [{ data: "complete" }]);
  });
});
