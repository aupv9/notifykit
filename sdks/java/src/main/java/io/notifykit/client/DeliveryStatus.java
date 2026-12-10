package io.notifykit.client;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** One external delivery of a notification. */
public final class DeliveryStatus {
    private final String channel;
    private final String destination;
    private final DeliveryState state;
    private final int attempts;
    private final String recipient;
    private final String lastError;
    private final Instant nextAttemptAt;
    private final Instant deliveredAt;

    DeliveryStatus(String channel, String destination, DeliveryState state, int attempts, String recipient,
            String lastError, Instant nextAttemptAt, Instant deliveredAt) {
        this.channel = channel;
        this.destination = destination;
        this.state = state;
        this.attempts = attempts;
        this.recipient = recipient;
        this.lastError = lastError;
        this.nextAttemptAt = nextAttemptAt;
        this.deliveredAt = deliveredAt;
    }

    /** {@code webhook}, {@code email}, {@code push}, … */
    public String channel() {
        return channel;
    }

    /** An endpoint name, an address, or a push device (its token masked). */
    public String destination() {
        return destination;
    }

    public DeliveryState state() {
        return state;
    }

    public int attempts() {
        return attempts;
    }

    /** For push: whose device it is. */
    public Optional<String> recipient() {
        return Optional.ofNullable(recipient);
    }

    public Optional<String> lastError() {
        return Optional.ofNullable(lastError);
    }

    /** For pending deliveries. */
    public Optional<Instant> nextAttemptAt() {
        return Optional.ofNullable(nextAttemptAt);
    }

    public Optional<Instant> deliveredAt() {
        return Optional.ofNullable(deliveredAt);
    }

    static DeliveryStatus fromMap(Map<?, ?> map, String context) {
        if (map.get("channel") instanceof String channel && map.get("destination") instanceof String destination
                && map.get("state") instanceof String wireState && DeliveryState.fromWire(wireState) != null
                && map.get("attempts") instanceof Number attempts) {
            return new DeliveryStatus(channel, destination, DeliveryState.fromWire(wireState), attempts.intValue(),
                    optionalString(map, "recipient"), optionalString(map, "last_error"),
                    Wire.optionalInstant(map, "next_attempt_at", "delivery", context),
                    Wire.optionalInstant(map, "delivered_at", "delivery", context));
        }
        throw Wire.unexpected("delivery", context);
    }

    private static String optionalString(Map<?, ?> map, String key) {
        return map.get(key) instanceof String value ? value : null;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof DeliveryStatus that && channel.equals(that.channel)
                && destination.equals(that.destination) && state == that.state && attempts == that.attempts
                && Objects.equals(recipient, that.recipient) && Objects.equals(lastError, that.lastError)
                && Objects.equals(nextAttemptAt, that.nextAttemptAt) && Objects.equals(deliveredAt, that.deliveredAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(channel, destination, state, attempts, recipient, lastError, nextAttemptAt, deliveredAt);
    }

    @Override
    public String toString() {
        return "DeliveryStatus{channel=" + channel + ", destination=" + destination + ", state=" + state
                + ", attempts=" + attempts + ", recipient=" + recipient + ", lastError=" + lastError
                + ", nextAttemptAt=" + nextAttemptAt + ", deliveredAt=" + deliveredAt + "}";
    }
}
