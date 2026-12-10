package io.notifykit.client;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Map;

/** Helpers for reading the server's answers. */
final class Wire {
    private Wire() {}

    static NotifyKitException unexpected(String what, String body) {
        String text = body == null ? "" : body;
        if (text.length() > 200) {
            text = text.substring(0, 200);
        }
        return new NotifyKitException("unexpected " + what + " from the server: " + text);
    }

    /** RFC 3339, {@code Z} or an offset. */
    static Instant instant(String text, String what, String context) {
        try {
            return Instant.parse(text);
        } catch (DateTimeParseException notUtc) {
            try {
                return OffsetDateTime.parse(text).toInstant();
            } catch (DateTimeParseException err) {
                throw unexpected(what, context);
            }
        }
    }

    /** {@code null} when absent; a timestamp otherwise. */
    static Instant optionalInstant(Map<?, ?> map, String key, String what, String context) {
        Object value = map.get(key);
        if (value == null) {
            return null;
        }
        if (value instanceof String text) {
            return instant(text, what, context);
        }
        throw unexpected(what, context);
    }
}
