package io.notifykit.client;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * A push to every registered device of every recipient.
 *
 * @param title the notification's title
 * @param body its text
 * @param data extra key/value pairs for the app (FCM {@code data}, APNs custom keys); may be empty
 */
public record PushMessage(String title, String body, Map<String, String> data) {
    public PushMessage {
        Objects.requireNonNull(title, "title");
        Objects.requireNonNull(body, "body");
        data = data == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(data));
    }

    /** A push without extra data. */
    public PushMessage(String title, String body) {
        this(title, body, Map.of());
    }

    Map<String, Object> toJson() {
        Map<String, Object> json = new LinkedHashMap<>();
        json.put("title", title);
        json.put("body", body);
        if (!data.isEmpty()) {
            json.put("data", data);
        }
        return json;
    }
}
