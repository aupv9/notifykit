package io.notifykit.client;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * The authenticated user's inbox: durable notifications, newest first, with read state. All
 * calls are retried like any request that is safe to repeat.
 */
public final class Inbox {
    private final NotifyKit client;

    Inbox(NotifyKit client) {
        this.client = client;
    }

    /** The newest page (20 items). */
    public InboxPage list() {
        return list(ListOptions.builder().build());
    }

    public InboxPage list(ListOptions options) {
        Map<String, String> query = new LinkedHashMap<>();
        if (options.before() != null) {
            query.put("before", options.before());
        }
        if (options.limit() != null) {
            query.put("limit", options.limit().toString());
        }
        if (options.unread()) {
            query.put("unread", "true");
        }
        return client.call("GET", "/v1/inbox", query, null, true, InboxPage::fromJson);
    }

    public long unreadCount() {
        return client.call("GET", "/v1/inbox/unread-count", Map.of(), null, true, body -> {
            if (Json.parse(body) instanceof Map<?, ?> map && map.get("unread") instanceof Number unread) {
                return unread.longValue();
            }
            throw Wire.unexpected("unread count", body);
        });
    }

    /**
     * Marks one notification read. Idempotent.
     *
     * @throws ApiException 404 {@code not_found} if it isn't in this inbox
     */
    public void markRead(String id) {
        Objects.requireNonNull(id, "id");
        client.call("POST", "/v1/inbox/" + NotifyKit.encodeSegment(id) + "/read", Map.of(), null, true,
                body -> null);
    }

    /** Marks everything read. Returns the cursor it marked through. */
    public String markAllRead() {
        return markAllRead(null);
    }

    /**
     * Marks everything up to and including {@code through} (a cursor) read, or everything when
     * it is {@code null}. Returns the cursor it marked through.
     */
    public String markAllRead(String through) {
        Map<String, Object> body = new LinkedHashMap<>();
        if (through != null) {
            body.put("through", through);
        }
        return client.call("POST", "/v1/inbox/read-all", Map.of(), Json.write(body), true, answer -> {
            if (Json.parse(answer) instanceof Map<?, ?> map && map.get("read_through") instanceof String cursor) {
                return cursor;
            }
            throw Wire.unexpected("answer", answer);
        });
    }
}
