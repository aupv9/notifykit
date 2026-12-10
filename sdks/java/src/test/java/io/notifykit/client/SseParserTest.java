package io.notifykit.client;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class SseParserTest {
    /** What NotifyKit sends: position, heartbeat, a durable and an ephemeral notification, expiry. */
    private static final String STREAM = String.join("\n",
            "retry: 1234",
            "id: 100",
            "",
            ":heartbeat",
            "",
            "event: ORDER_COMPLETED",
            "data: {\"id\":\"a\",\"cursor\":\"101\",\"type\":\"ORDER_COMPLETED\",\"created_at\":\"2026-01-01T00:00:00Z\","
                    + "\"payload\":{\"text\":\"héllo ✓ 🎉\"}}",
            "id: 101",
            "",
            "event: TYPING",
            "data: {\"id\":\"b\",\"type\":\"TYPING\",\"created_at\":\"2026-01-01T00:00:01Z\",\"payload\":null}",
            "",
            "event: notifykit.reauthenticate",
            "data: {\"reason\":\"token_expired\"}",
            "",
            "");

    private static final List<SseParser.Frame> EXPECTED = List.of(
            new SseParser.Frame(null, null, "100", 1234L),
            new SseParser.Frame("ORDER_COMPLETED",
                    "{\"id\":\"a\",\"cursor\":\"101\",\"type\":\"ORDER_COMPLETED\",\"created_at\":\"2026-01-01T00:00:00Z\","
                            + "\"payload\":{\"text\":\"héllo ✓ 🎉\"}}",
                    "101", null),
            new SseParser.Frame("TYPING",
                    "{\"id\":\"b\",\"type\":\"TYPING\",\"created_at\":\"2026-01-01T00:00:01Z\",\"payload\":null}",
                    null, null),
            new SseParser.Frame("notifykit.reauthenticate", "{\"reason\":\"token_expired\"}", null, null));

    private static List<SseParser.Frame> parse(byte[]... chunks) {
        List<SseParser.Frame> frames = new ArrayList<>();
        SseParser parser = new SseParser(frames::add);
        for (byte[] chunk : chunks) {
            parser.push(ByteBuffer.wrap(chunk));
        }
        return frames;
    }

    private static List<SseParser.Frame> parse(String... chunks) {
        return parse(java.util.Arrays.stream(chunks)
                .map(chunk -> chunk.getBytes(StandardCharsets.UTF_8))
                .toArray(byte[][]::new));
    }

    @Test
    void wholeStream() {
        assertEquals(EXPECTED, parse(STREAM));
    }

    @Test
    void splitAtEveryByteInEveryLineEnding() {
        for (String ending : List.of("\n", "\r\n", "\r")) {
            byte[] bytes = STREAM.replace("\n", ending).getBytes(StandardCharsets.UTF_8);
            for (int at = 0; at <= bytes.length; at++) {
                byte[] head = java.util.Arrays.copyOfRange(bytes, 0, at);
                byte[] tail = java.util.Arrays.copyOfRange(bytes, at, bytes.length);
                assertEquals(EXPECTED, parse(head, tail), ending.replace("\r", "CR").replace("\n", "LF") + " at " + at);
            }
            byte[][] single = new byte[bytes.length][];
            for (int i = 0; i < bytes.length; i++) {
                single[i] = new byte[] {bytes[i]};
            }
            assertEquals(EXPECTED, parse(single), "one byte at a time");
        }
    }

    @Test
    void multiLineDataNoSpaceAfterColonBareFieldNames() {
        assertEquals(List.of(new SseParser.Frame(null, "one\ntwo\n", null, null)),
                parse("data:one\ndata: two\ndata\n\n"));
        assertEquals(List.of(new SseParser.Frame("", "x", null, null)), parse("event\ndata: x\n\n"));
    }

    @Test
    void ignoresWhatTheSpecIgnores() {
        assertEquals(List.of(new SseParser.Frame(null, "bom", null, null)),
                parse("﻿data: bom\n\n", "foo: bar\nretry: soon\nid: a\0b\n\n", ": only a comment\n\n"));
    }

    @Test
    void anUnfinishedFrameAtTheEndIsNotDispatched() {
        assertEquals(List.of(new SseParser.Frame(null, "complete", null, null)),
                parse("data: complete\n\ndata: cut off\n"));
    }
}
