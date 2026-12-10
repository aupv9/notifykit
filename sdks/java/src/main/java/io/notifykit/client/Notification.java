package io.notifykit.client;

import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** A notification as recipients see it. */
public class Notification {
    private final String id;
    private final String cursor;
    private final String type;
    private final Instant createdAt;
    private final String payloadJson;
    private final Object payload;

    Notification(String id, String cursor, String type, Instant createdAt, String payloadJson, Object payload) {
        this.id = id;
        this.cursor = cursor;
        this.type = type;
        this.createdAt = createdAt;
        this.payloadJson = payloadJson;
        this.payload = payload;
    }

    Notification(Notification other) {
        this(other.id, other.cursor, other.type, other.createdAt, other.payloadJson, other.payload);
    }

    public String id() {
        return id;
    }

    /** Durable notifications only. Opaque: compare cursors only for equality. */
    public Optional<String> cursor() {
        return Optional.ofNullable(cursor);
    }

    /** The event type it was published with. */
    public String type() {
        return type;
    }

    public Instant createdAt() {
        return createdAt;
    }

    /**
     * The payload exactly as the server sent it ({@code "null"} when there is none). Bind it with
     * your JSON library: {@code mapper.readValue(n.payloadJson(), Order.class)}.
     */
    public String payloadJson() {
        return payloadJson;
    }

    /**
     * The payload as plain Java values: {@code Map<String, Object>}, {@code List<Object>},
     * {@code String}, {@code Integer}/{@code Long}/{@code BigInteger}, {@code Double},
     * {@code Boolean} or {@code null}.
     */
    public Object payload() {
        return payload;
    }

    /** Parses one notification (an SSE {@code data:} body). */
    static Notification fromJson(String text) {
        Json.Captured parsed = Json.parseCapturing(text, "payload");
        if (!(parsed.value() instanceof Map<?, ?> map)) {
            throw Wire.unexpected("notification", text);
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> object = (Map<String, Object>) map;
        return fromMap(object, parsed.rawOf(object), text);
    }

    static Notification fromMap(Map<String, Object> map, String rawPayload, String context) {
        if (map.get("id") instanceof String id && map.get("type") instanceof String type
                && map.get("created_at") instanceof String created) {
            Instant createdAt;
            try {
                createdAt = Instant.parse(created);
            } catch (DateTimeParseException err) {
                throw Wire.unexpected("notification", context);
            }
            String cursor = map.get("cursor") instanceof String c ? c : null;
            Object payload = map.get("payload");
            String payloadJson = rawPayload != null ? rawPayload : Json.write(payload);
            return new Notification(id, cursor, type, createdAt, payloadJson, payload);
        }
        throw Wire.unexpected("notification", context);
    }

    @Override
    public boolean equals(Object other) {
        return other != null && other.getClass() == getClass() && other instanceof Notification that
                && id.equals(that.id) && Objects.equals(cursor, that.cursor) && type.equals(that.type)
                && createdAt.equals(that.createdAt) && payloadJson.equals(that.payloadJson);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, cursor, type, createdAt, payloadJson);
    }

    @Override
    public String toString() {
        return "Notification{id=" + id + ", cursor=" + cursor + ", type=" + type + ", createdAt=" + createdAt
                + ", payload=" + payloadJson + "}";
    }
}
