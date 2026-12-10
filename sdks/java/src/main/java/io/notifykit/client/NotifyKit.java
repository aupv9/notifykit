package io.notifykit.client;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

/**
 * A NotifyKit server client. Thread-safe; share one per server.
 *
 * <pre>{@code
 * NotifyKit notify = NotifyKit.builder()
 *     .baseUrl("https://notify.example.com")
 *     .token(System.getenv("NOTIFYKIT_SERVICE_TOKEN"))
 *     .build();
 *
 * Receipt receipt = notify.publish(PublishRequest.builder()
 *     .tenantId("acme")
 *     .target(Target.user("alice"))
 *     .eventType("ORDER_COMPLETED")
 *     .durable()
 *     .payload(Map.of("orderId", "SO123"))
 *     .build());
 * }</pre>
 *
 * <p>Calls block the calling thread. Interrupting it abandons the request and throws {@link
 * CancellationException} with the interrupt status kept.
 */
public final class NotifyKit {
    static final String VERSION = "0.1.0";

    private static final long RETRY_BASE_MS = 500;
    private static final long RETRY_MAX_MS = 8_000;
    private static final long RETRY_AFTER_MAX_MS = 60_000;

    private final String baseUrl;
    private final String token;
    private final TokenProvider tokenProvider;
    private final String devTenant;
    private final String devUser;
    private final Map<String, String> headers;
    private final HttpClient http;
    private final Duration timeout;
    private final int maxRetries;
    private final Inbox inbox;
    private final Devices devices;
    private final Webhooks webhooks;

    private NotifyKit(Builder builder) {
        if (builder.baseUrl == null || builder.baseUrl.isBlank()) {
            throw new IllegalArgumentException("baseUrl is required");
        }
        this.baseUrl = builder.baseUrl.replaceAll("/+$", "");
        URI uri = URI.create(baseUrl);
        if (!"http".equalsIgnoreCase(uri.getScheme()) && !"https".equalsIgnoreCase(uri.getScheme())) {
            throw new IllegalArgumentException("baseUrl must be http:// or https://, got " + builder.baseUrl);
        }
        this.token = builder.token;
        this.tokenProvider = builder.tokenProvider;
        this.devTenant = builder.devTenant;
        this.devUser = builder.devUser;
        this.headers = Map.copyOf(builder.headers);
        this.timeout = builder.timeout;
        this.maxRetries = builder.maxRetries;
        this.http = builder.httpClient != null
                ? builder.httpClient
                : HttpClient.newBuilder().connectTimeout(builder.timeout).build();
        this.inbox = new Inbox(this);
        this.devices = new Devices(this);
        this.webhooks = new Webhooks(this);
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Accepts a notification. Durable notifications are retried on connection errors, 408, 429
     * and 5xx, with the same idempotency key, so at most one is delivered; ephemeral ones are
     * never retried.
     *
     * @throws ApiException the server refused it ({@code status}, {@code code})
     * @throws ConnectionException no answer
     */
    public Receipt publish(PublishRequest request) {
        Objects.requireNonNull(request, "request");
        boolean durable = request.deliveryMode() == DeliveryMode.DURABLE;
        String key = request.idempotencyKey().orElse(durable ? UUID.randomUUID().toString() : null);
        return call("POST", "/v1/notifications", Map.of(), request.toJson(key), durable, Receipt::fromJson);
    }

    /** The authenticated user's inbox (needs a user token). */
    public Inbox inbox() {
        return inbox;
    }

    /** The authenticated user's push devices (needs a user token). */
    public Devices devices() {
        return devices;
    }

    /** A tenant's own webhook endpoints (needs a service token). */
    public Webhooks webhooks() {
        return webhooks;
    }

    /**
     * What became of a durable notification's external deliveries (service token, same tenant
     * scope as publishing). Retried like any request that is safe to repeat.
     *
     * @return empty if the tenant has no such durable notification
     * @throws ApiException 403 {@code forbidden_tenant} for a tenant outside the token's scope
     */
    public Optional<DeliveryReport> deliveryReport(String tenantId, String notificationId) {
        Objects.requireNonNull(tenantId, "tenantId");
        String path = "/v1/notifications/" + encodeSegment(Objects.requireNonNull(notificationId, "notificationId"))
                + "/deliveries";
        try {
            return Optional.of(call("GET", path, Map.of("tenant_id", tenantId), null, true, DeliveryReport::fromJson));
        } catch (ApiException err) {
            if (err.status() == 404) {
                return Optional.empty();
            }
            throw err;
        }
    }

    /** Streams the authenticated user's notifications from now on; see {@link Subscription}. */
    public Subscription subscribe(SubscriptionListener listener) {
        return subscribe(SubscribeOptions.defaults(), listener);
    }

    /**
     * Streams the authenticated user's notifications (Server-Sent Events) on a thread of its
     * own, reconnecting and resuming after the last cursor until {@link Subscription#close()}.
     */
    public Subscription subscribe(SubscribeOptions options, SubscriptionListener listener) {
        return Subscription.start(this, Objects.requireNonNull(options, "options"),
                Objects.requireNonNull(listener, "listener"));
    }

    // ------------------------------------------------------------------ internals

    URI uri(String path, Map<String, String> query) {
        StringBuilder url = new StringBuilder(baseUrl).append(path);
        char separator = '?';
        for (Map.Entry<String, String> entry : query.entrySet()) {
            url.append(separator)
                    .append(URLEncoder.encode(entry.getKey(), StandardCharsets.UTF_8))
                    .append('=')
                    .append(URLEncoder.encode(entry.getValue(), StandardCharsets.UTF_8));
            separator = '&';
        }
        return URI.create(url.toString());
    }

    HttpClient http() {
        return http;
    }

    /** Whether a rejected token can be replaced by asking again. */
    boolean refreshableToken() {
        return tokenProvider != null;
    }

    /** Headers for a request: {@code extra}, the caller's, then credentials. */
    Map<String, String> headers(boolean forceRefresh, Map<String, String> extra) {
        Map<String, String> all = new LinkedHashMap<>();
        all.put("user-agent", "notifykit-java/" + VERSION);
        all.putAll(extra);
        all.putAll(headers);
        String bearer = tokenProvider != null ? tokenProvider.token(forceRefresh) : token;
        if (bearer != null && !bearer.isEmpty()) {
            all.put("authorization", "Bearer " + bearer);
        }
        if (devTenant != null) {
            all.put("x-notifykit-tenant", devTenant);
            all.put("x-notifykit-user", devUser);
        }
        return all;
    }

    <T> T call(String method, String path, Map<String, String> query, String body, boolean idempotent,
            Function<String, T> parse) {
        int attempt = 0;
        boolean forceRefresh = false;
        boolean refreshed = false;
        while (true) {
            Map<String, String> extra = new LinkedHashMap<>();
            extra.put("accept", "application/json");
            if (body != null) {
                extra.put("content-type", "application/json");
            }
            HttpRequest.Builder request = HttpRequest.newBuilder(uri(path, query))
                    .timeout(timeout)
                    .method(method, body == null
                            ? HttpRequest.BodyPublishers.noBody()
                            : HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
            headers(forceRefresh, extra).forEach(request::header);

            NotifyKitException error;
            Long retryAfter = null;
            CompletableFuture<HttpResponse<String>> future =
                    http.sendAsync(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            try {
                // The request timeout covers the headers; this covers the body too.
                HttpResponse<String> response = future.get(timeout.toMillis() + 1_000, TimeUnit.MILLISECONDS);
                int status = response.statusCode();
                if (status >= 200 && status < 300) {
                    return parse.apply(response.body());
                }
                error = ApiException.from(status, response.body());
                retryAfter = parseRetryAfter(response.headers().firstValue("retry-after"));
            } catch (InterruptedException err) {
                future.cancel(true);
                Thread.currentThread().interrupt();
                throw cancelled(method, path, err);
            } catch (TimeoutException err) {
                future.cancel(true);
                error = timedOut(method, path, err);
            } catch (ExecutionException err) {
                Throwable cause = err.getCause();
                if (cause instanceof HttpTimeoutException) {
                    error = timedOut(method, path, cause);
                } else if (cause instanceof IOException) {
                    error = new ConnectionException(method + " " + path + " failed: " + describe(cause), cause);
                } else {
                    throw new NotifyKitException(method + " " + path + " failed: " + describe(cause), cause);
                }
            }
            if (error instanceof ApiException api && api.status() == 401 && refreshableToken() && !refreshed) {
                refreshed = true;
                forceRefresh = true;
                continue;
            }
            boolean retryable = error instanceof ConnectionException
                    || (error instanceof ApiException api && api.isRetryable());
            if (!idempotent || !retryable || attempt >= maxRetries) {
                throw error;
            }
            try {
                Thread.sleep(retryAfter != null ? retryAfter : backoff(attempt));
            } catch (InterruptedException err) {
                Thread.currentThread().interrupt();
                throw cancelled(method, path, err);
            }
            attempt++;
        }
    }

    private ConnectionException timedOut(String method, String path, Throwable cause) {
        return new ConnectionException(method + " " + path + " timed out after " + timeout.toMillis() + " ms", cause);
    }

    private static CancellationException cancelled(String method, String path, InterruptedException cause) {
        CancellationException cancelled = new CancellationException(method + " " + path + " interrupted");
        cancelled.initCause(cause);
        return cancelled;
    }

    /** Exponential, from 500 ms to 8 s, with "equal jitter" (half fixed, half random). */
    private static long backoff(int attempt) {
        long ceiling = Math.min(RETRY_MAX_MS, RETRY_BASE_MS << Math.min(attempt, 20));
        return ceiling / 2 + ThreadLocalRandom.current().nextLong(ceiling / 2 + 1);
    }

    static Long parseRetryAfter(Optional<String> header) {
        if (header.isEmpty()) {
            return null;
        }
        String value = header.get().strip();
        long ms;
        try {
            ms = (long) (Double.parseDouble(value) * 1000);
        } catch (NumberFormatException notSeconds) {
            try {
                ZonedDateTime at = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME);
                ms = Duration.between(ZonedDateTime.now(at.getZone()), at).toMillis();
            } catch (DateTimeParseException notDate) {
                return null;
            }
        }
        return ms >= 0 ? Math.min(ms, RETRY_AFTER_MAX_MS) : null;
    }

    static String describe(Throwable err) {
        if (err == null) {
            return "unknown error";
        }
        String message = err.getMessage();
        String text = message == null || message.isEmpty() ? err.getClass().getSimpleName() : message;
        Throwable cause = err.getCause();
        if (cause != null && cause != err && cause.getMessage() != null && !text.contains(cause.getMessage())) {
            text += ": " + cause.getMessage();
        }
        return text;
    }

    /** Percent-encodes one path segment (RFC 3986 unreserved characters stay). */
    static String encodeSegment(String segment) {
        StringBuilder out = new StringBuilder();
        for (byte b : segment.getBytes(StandardCharsets.UTF_8)) {
            char c = (char) (b & 0xff);
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
                    || c == '-' || c == '.' || c == '_' || c == '~') {
                out.append(c);
            } else {
                out.append('%').append(String.format("%02X", b & 0xff));
            }
        }
        return out.toString();
    }

    public static final class Builder {
        private String baseUrl;
        private String token;
        private TokenProvider tokenProvider;
        private String devTenant;
        private String devUser;
        private final Map<String, String> headers = new LinkedHashMap<>();
        private Duration timeout = Duration.ofSeconds(10);
        private int maxRetries = 2;
        private HttpClient httpClient;

        private Builder() {}

        /** Where the server is, e.g. {@code https://notify.example.com} (without {@code /v1}). */
        public Builder baseUrl(String baseUrl) {
            this.baseUrl = baseUrl;
            return this;
        }

        /**
         * A static bearer token: a service token (publishing) or a user token (inbox, streams).
         * A 401 with it is final.
         */
        public Builder token(String token) {
            this.token = token;
            this.tokenProvider = null;
            return this;
        }

        /**
         * Asked for a bearer token before every request and stream connection; asked again with
         * {@code forceRefresh} after the server rejected or expired the previous one.
         */
        public Builder tokenProvider(TokenProvider tokenProvider) {
            this.tokenProvider = tokenProvider;
            this.token = null;
            return this;
        }

        /**
         * Dev auth mode only: the identity to claim. The server trusts it blindly, so this never
         * works against a server in JWT mode.
         */
        public Builder devIdentity(String tenantId, String userId) {
            this.devTenant = Objects.requireNonNull(tenantId, "tenantId");
            this.devUser = Objects.requireNonNull(userId, "userId");
            return this;
        }

        /** Sent with every request. */
        public Builder header(String name, String value) {
            headers.put(name.toLowerCase(java.util.Locale.ROOT), value);
            return this;
        }

        /** Per attempt; default 10 s. Also the connect timeout of the default HTTP client. */
        public Builder timeout(Duration timeout) {
            if (timeout.isNegative() || timeout.isZero()) {
                throw new IllegalArgumentException("timeout must be positive");
            }
            this.timeout = timeout;
            return this;
        }

        /** Retries of requests that are safe to repeat; default 2. */
        public Builder maxRetries(int maxRetries) {
            this.maxRetries = Math.max(0, maxRetries);
            return this;
        }

        /** An {@link HttpClient} to use (proxy, TLS, executor settings) instead of a default one. */
        public Builder httpClient(HttpClient httpClient) {
            this.httpClient = httpClient;
            return this;
        }

        public NotifyKit build() {
            return new NotifyKit(this);
        }
    }
}
