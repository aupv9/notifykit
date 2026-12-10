package io.notifykit.client;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * A tenant's own webhook endpoints: service token, same tenant scope as publishing ({@link
 * ApiException} 403 {@code forbidden_tenant} outside it). The server needs {@code
 * channels.tenant_webhooks.enabled}.
 *
 * <p>Durable notifications of the tenant whose type matches an endpoint's {@code eventTypes} are
 * POSTed to it, signed (Standard Webhooks) with its secret, which only {@link #create} and {@link
 * #rotateSecret} return. {@code list}, {@code get}, {@code update} and {@code delete} are retried
 * like any request that is safe to repeat; {@code create} and {@code rotateSecret} are not.
 */
public final class Webhooks {
    private static final String ROOT = "/v1/webhooks";

    private final NotifyKit client;

    Webhooks(NotifyKit client) {
        this.client = client;
    }

    /**
     * Registers an endpoint; the result carries its {@link WebhookEndpoint#secret() secret}. Not
     * retried: a repeat would create a second endpoint.
     *
     * @throws ApiException 422 {@code invalid_endpoint} for a URL or filter the server refuses,
     *     409 {@code limit_reached} when the tenant has too many
     */
    public WebhookEndpoint create(String tenantId, WebhookEndpointCreate endpoint) {
        String body = Objects.requireNonNull(endpoint, "endpoint").toJson();
        return client.call("POST", ROOT, query(tenantId), body, false, WebhookEndpoint::fromJson);
    }

    /** Oldest first, without secrets. */
    public List<WebhookEndpoint> list(String tenantId) {
        return client.call("GET", ROOT, query(tenantId), null, true, WebhookEndpoint::listFromJson);
    }

    /** Empty if the tenant has no such endpoint. */
    public Optional<WebhookEndpoint> get(String tenantId, String id) {
        return orEmpty(() -> client.call("GET", path(id), query(tenantId), null, true, WebhookEndpoint::fromJson));
    }

    /** Changes the fields set; empty if the tenant has no such endpoint. */
    public Optional<WebhookEndpoint> update(String tenantId, String id, WebhookEndpointUpdate update) {
        String body = Objects.requireNonNull(update, "update").toJson();
        return orEmpty(() -> client.call("PATCH", path(id), query(tenantId), body, true, WebhookEndpoint::fromJson));
    }

    /** {@code false} if the tenant had no such endpoint. */
    public boolean delete(String tenantId, String id) {
        return orEmpty(() -> client.call("DELETE", path(id), query(tenantId), null, true, answer -> Boolean.TRUE))
                .isPresent();
    }

    /** {@link #rotateSecret(String, String, Duration)} with the server's grace period (a day). */
    public Optional<WebhookEndpoint> rotateSecret(String tenantId, String id) {
        return rotate(tenantId, id, "{}");
    }

    /**
     * Replaces the endpoint's secret; the result carries the new one. The old one keeps signing
     * for {@code grace} (at most 7 days), so the receiver can switch without missing deliveries.
     * Not retried: a repeat would replace the secret again.
     *
     * @return empty if the tenant has no such endpoint
     */
    public Optional<WebhookEndpoint> rotateSecret(String tenantId, String id, Duration grace) {
        long seconds = Objects.requireNonNull(grace, "grace").toSeconds();
        if (seconds < 0) {
            throw new IllegalArgumentException("grace must not be negative");
        }
        return rotate(tenantId, id, Json.write(Map.of("grace_secs", seconds)));
    }

    private Optional<WebhookEndpoint> rotate(String tenantId, String id, String body) {
        return orEmpty(() -> client.call("POST", path(id) + "/rotate-secret", query(tenantId), body, false,
                WebhookEndpoint::fromJson));
    }

    private static Map<String, String> query(String tenantId) {
        return Map.of("tenant_id", Objects.requireNonNull(tenantId, "tenantId"));
    }

    private static String path(String id) {
        return ROOT + "/" + NotifyKit.encodeSegment(Objects.requireNonNull(id, "id"));
    }

    private interface Call<T> {
        T run();
    }

    /** A 404 means there is no such endpoint. */
    private static <T> Optional<T> orEmpty(Call<T> call) {
        try {
            return Optional.of(call.run());
        } catch (ApiException err) {
            if (err.status() == 404) {
                return Optional.empty();
            }
            throw err;
        }
    }
}
