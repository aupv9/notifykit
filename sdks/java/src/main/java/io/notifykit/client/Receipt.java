package io.notifykit.client;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** The server's answer to {@link NotifyKit#publish}. */
public final class Receipt {
    private final String id;
    private final String cursor;
    private final boolean duplicate;

    Receipt(String id, String cursor, boolean duplicate) {
        this.id = id;
        this.cursor = cursor;
        this.duplicate = duplicate;
    }

    public String id() {
        return id;
    }

    /** Durable notifications only: their position in the tenant's stream. */
    public Optional<String> cursor() {
        return Optional.ofNullable(cursor);
    }

    /** {@code true} when the idempotency key was already used: nothing new was sent. */
    public boolean duplicate() {
        return duplicate;
    }

    static Receipt fromJson(String body) {
        Object json = Json.parse(body);
        if (json instanceof Map<?, ?> map && map.get("id") instanceof String id
                && map.get("duplicate") instanceof Boolean duplicate) {
            return new Receipt(id, map.get("cursor") instanceof String c ? c : null, duplicate);
        }
        throw Wire.unexpected("receipt", body);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Receipt that && id.equals(that.id) && Objects.equals(cursor, that.cursor)
                && duplicate == that.duplicate;
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, cursor, duplicate);
    }

    @Override
    public String toString() {
        return "Receipt{id=" + id + ", cursor=" + cursor + ", duplicate=" + duplicate + "}";
    }
}
