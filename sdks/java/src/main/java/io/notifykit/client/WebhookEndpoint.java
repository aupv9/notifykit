package io.notifykit.client;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** A tenant's webhook endpoint; see {@link Webhooks}. */
public final class WebhookEndpoint {
    private final String id;
    private final String url;
    private final String description;
    private final List<String> eventTypes;
    private final boolean enabled;
    private final Instant createdAt;
    private final Instant updatedAt;
    private final Instant previousSecretExpiresAt;
    private final String secret;

    WebhookEndpoint(String id, String url, String description, List<String> eventTypes, boolean enabled,
            Instant createdAt, Instant updatedAt, Instant previousSecretExpiresAt, String secret) {
        this.id = id;
        this.url = url;
        this.description = description;
        this.eventTypes = List.copyOf(eventTypes);
        this.enabled = enabled;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
        this.previousSecretExpiresAt = previousSecretExpiresAt;
        this.secret = secret;
    }

    /** {@code wh_…}; also the {@code destination} of its deliveries in a {@link DeliveryReport}. */
    public String id() {
        return id;
    }

    public String url() {
        return url;
    }

    public String description() {
        return description;
    }

    /** Event types it receives; {@code ORDER_*} matches a prefix; empty: all of them. */
    public List<String> eventTypes() {
        return eventTypes;
    }

    public boolean enabled() {
        return enabled;
    }

    public Instant createdAt() {
        return createdAt;
    }

    public Instant updatedAt() {
        return updatedAt;
    }

    /** Until then, a rotated-out secret signs deliveries too. */
    public Optional<Instant> previousSecretExpiresAt() {
        return Optional.ofNullable(previousSecretExpiresAt);
    }

    /**
     * The signing secret ({@code whsec_…}): only in what {@link Webhooks#create} and {@link
     * Webhooks#rotateSecret} return. Verify the {@code webhook-signature} header with it
     * (Standard Webhooks).
     */
    public Optional<String> secret() {
        return Optional.ofNullable(secret);
    }

    static WebhookEndpoint fromJson(String body) {
        if (Json.parse(body) instanceof Map<?, ?> map) {
            return fromMap(map, body);
        }
        throw Wire.unexpected("webhook endpoint", body);
    }

    static List<WebhookEndpoint> listFromJson(String body) {
        if (Json.parse(body) instanceof Map<?, ?> map && map.get("endpoints") instanceof List<?> raw) {
            List<WebhookEndpoint> endpoints = new ArrayList<>(raw.size());
            for (Object item : raw) {
                if (!(item instanceof Map<?, ?> endpoint)) {
                    throw Wire.unexpected("webhook endpoint", body);
                }
                endpoints.add(fromMap(endpoint, body));
            }
            return endpoints;
        }
        throw Wire.unexpected("webhook endpoint list", body);
    }

    private static WebhookEndpoint fromMap(Map<?, ?> map, String context) {
        if (map.get("id") instanceof String id && map.get("url") instanceof String url
                && map.get("description") instanceof String description
                && map.get("event_types") instanceof List<?> rawTypes
                && map.get("enabled") instanceof Boolean enabled
                && map.get("created_at") instanceof String createdAt
                && map.get("updated_at") instanceof String updatedAt) {
            List<String> eventTypes = new ArrayList<>(rawTypes.size());
            for (Object type : rawTypes) {
                if (!(type instanceof String text)) {
                    throw Wire.unexpected("webhook endpoint", context);
                }
                eventTypes.add(text);
            }
            return new WebhookEndpoint(id, url, description, eventTypes, enabled,
                    Wire.instant(createdAt, "webhook endpoint", context),
                    Wire.instant(updatedAt, "webhook endpoint", context),
                    Wire.optionalInstant(map, "previous_secret_expires_at", "webhook endpoint", context),
                    map.get("secret") instanceof String secret ? secret : null);
        }
        throw Wire.unexpected("webhook endpoint", context);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof WebhookEndpoint that && id.equals(that.id) && url.equals(that.url)
                && description.equals(that.description) && eventTypes.equals(that.eventTypes)
                && enabled == that.enabled && createdAt.equals(that.createdAt) && updatedAt.equals(that.updatedAt)
                && Objects.equals(previousSecretExpiresAt, that.previousSecretExpiresAt)
                && Objects.equals(secret, that.secret);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, url, description, eventTypes, enabled, createdAt, updatedAt, previousSecretExpiresAt,
                secret);
    }

    /** Without the secret, so endpoints can be logged. */
    @Override
    public String toString() {
        return "WebhookEndpoint{id=" + id + ", url=" + url + ", description=" + description + ", eventTypes="
                + eventTypes + ", enabled=" + enabled + ", createdAt=" + createdAt + ", updatedAt=" + updatedAt
                + ", previousSecretExpiresAt=" + previousSecretExpiresAt
                + (secret == null ? "" : ", secret=<redacted>") + "}";
    }
}
