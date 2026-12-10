package io.notifykit.client;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;

/**
 * Incremental Server-Sent Events parser (WHATWG HTML, "event stream interpretation"), fed bytes
 * as they arrive in arbitrary chunks.
 *
 * <p>Lines are split on bytes (CR and LF never occur inside a UTF-8 sequence) and decoded whole,
 * so a character split across chunks is never mangled. Unlike a browser's {@code EventSource} it
 * reports every frame, including those without {@code data}: NotifyKit's first frame carries
 * only {@code retry} and {@code id}, the stream's starting position.
 */
final class SseParser {
    /**
     * One frame; absent fields are {@code null}.
     *
     * @param event {@code event:}; absent means "message"
     * @param data {@code data:} lines joined by "\n"
     * @param id {@code id:}, when the frame set one
     * @param retry {@code retry:} in milliseconds, when valid
     */
    record Frame(String event, String data, String id, Long retry) {}

    private final Consumer<Frame> onFrame;
    private final ByteArrayOutputStream line = new ByteArrayOutputStream(256);
    private boolean firstLine = true;
    private boolean afterCR;
    private String event;
    private StringBuilder data;
    private String id;
    private Long retry;
    private int fields;

    SseParser(Consumer<Frame> onFrame) {
        this.onFrame = onFrame;
    }

    void push(ByteBuffer buffer) {
        if (buffer.hasArray()) {
            push(buffer.array(), buffer.arrayOffset() + buffer.position(), buffer.remaining());
            buffer.position(buffer.limit());
        } else {
            byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            push(bytes, 0, bytes.length);
        }
    }

    void push(byte[] bytes, int offset, int length) {
        for (int i = offset; i < offset + length; i++) {
            byte b = bytes[i];
            // A CR may be the first half of CRLF, even across chunks.
            if (afterCR) {
                afterCR = false;
                if (b == '\n') {
                    continue;
                }
            }
            if (b == '\n' || b == '\r') {
                String text = line.toString(StandardCharsets.UTF_8);
                line.reset();
                if (firstLine) {
                    firstLine = false;
                    if (text.startsWith("﻿")) {
                        text = text.substring(1);
                    }
                }
                line(text);
                afterCR = b == '\r';
            } else {
                line.write(b);
            }
        }
    }

    private void line(String text) {
        if (text.isEmpty()) {
            dispatch();
            return;
        }
        if (text.charAt(0) == ':') {
            return; // comment (heartbeats)
        }
        int colon = text.indexOf(':');
        String field = colon < 0 ? text : text.substring(0, colon);
        String value = colon < 0 ? "" : text.substring(colon + 1);
        if (value.startsWith(" ")) {
            value = value.substring(1);
        }
        switch (field) {
            case "data" -> {
                if (data == null) {
                    data = new StringBuilder(value);
                } else {
                    data.append('\n').append(value);
                }
            }
            case "event" -> event = value;
            case "id" -> {
                if (value.indexOf('\0') >= 0) {
                    return;
                }
                id = value;
            }
            case "retry" -> {
                if (value.isEmpty() || !value.chars().allMatch(c -> c >= '0' && c <= '9')) {
                    return;
                }
                try {
                    retry = Long.parseLong(value);
                } catch (NumberFormatException tooLong) {
                    return;
                }
            }
            default -> {
                return;
            }
        }
        fields++;
    }

    private void dispatch() {
        if (fields == 0) {
            return;
        }
        Frame frame = new Frame(event, data == null ? null : data.toString(), id, retry);
        event = null;
        data = null;
        id = null;
        retry = null;
        fields = 0;
        onFrame.accept(frame);
    }
}
