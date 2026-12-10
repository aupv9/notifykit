package io.notifykit.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Request semantics against a scripted HTTP server: what is retried, with which idempotency key,
 * and how errors surface.
 */
class ClientTest {
    /** One request as the server saw it. */
    record Seen(String method, String uri, Map<String, List<String>> headers, String body) {
        String header(String name) {
            List<String> values = headers.get(name);
            return values == null ? null : values.get(0);
        }

        Map<?, ?> json() {
            return (Map<?, ?>) Json.parse(body);
        }
    }

    interface Reply {
        void answer(HttpExchange exchange) throws IOException;
    }

    private final List<HttpServer> servers = new ArrayList<>();

    @AfterEach
    void stopServers() {
        servers.forEach(server -> server.stop(0));
    }

    /** Answers requests with {@code replies} in turn (the last one repeats) and records them. */
    private Scripted scripted(Reply... replies) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        List<Seen> seen = new CopyOnWriteArrayList<>();
        server.createContext("/", exchange -> {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            Map<String, List<String>> headers = new java.util.TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            headers.putAll(exchange.getRequestHeaders());
            seen.add(new Seen(exchange.getRequestMethod(), exchange.getRequestURI().getRawPath()
                    + (exchange.getRequestURI().getRawQuery() == null ? "" : "?" + exchange.getRequestURI().getRawQuery()),
                    headers, body));
            replies[Math.min(seen.size(), replies.length) - 1].answer(exchange);
        });
        server.setExecutor(java.util.concurrent.Executors.newCachedThreadPool());
        server.start();
        servers.add(server);
        return new Scripted("http://127.0.0.1:" + server.getAddress().getPort(), seen);
    }

    record Scripted(String url, List<Seen> seen) {}

    static Reply json(int status, String body, String... headers) {
        return exchange -> {
            exchange.getResponseHeaders().add("content-type", "application/json");
            for (int i = 0; i < headers.length; i += 2) {
                exchange.getResponseHeaders().add(headers[i], headers[i + 1]);
            }
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        };
    }

    static final Reply ACCEPTED = json(202, "{\"id\":\"n1\",\"cursor\":\"7\",\"duplicate\":false}");
    static final Reply UNAVAILABLE =
            json(503, "{\"error\":\"unavailable\",\"message\":\"temporarily unable to accept notifications\"}");
    static final Reply NEVER = exchange -> {
        try {
            Thread.sleep(5_000);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    };

    static PublishRequest durable() {
        return PublishRequest.builder()
                .tenantId("acme")
                .target(Target.user("alice"))
                .eventType("ORDER_COMPLETED")
                .durable()
                .payload(Map.of("orderId", "SO123"))
                .build();
    }

    @Test
    void durableIsRetriedOn503WithOneGeneratedIdempotencyKey() throws IOException {
        Scripted server = scripted(UNAVAILABLE, UNAVAILABLE, ACCEPTED);
        NotifyKit client = NotifyKit.builder().baseUrl(server.url()).maxRetries(2).build();
        Receipt receipt = client.publish(durable());

        assertEquals("n1", receipt.id());
        assertEquals(Optional.of("7"), receipt.cursor());
        assertFalse(receipt.duplicate());
        assertEquals(3, server.seen().size());
        var keys = new HashSet<Object>();
        server.seen().forEach(request -> keys.add(request.json().get("idempotency_key")));
        assertEquals(1, keys.size(), "the same key on every attempt");
        String key = (String) keys.iterator().next();
        assertTrue(key.matches("[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"), key);
        assertEquals("{\"tenant_id\":\"acme\",\"target\":{\"type\":\"user\",\"id\":\"alice\"},"
                + "\"event_type\":\"ORDER_COMPLETED\",\"delivery_mode\":\"durable\",\"idempotency_key\":\"" + key
                + "\",\"payload\":{\"orderId\":\"SO123\"}}", server.seen().get(0).body());
        assertEquals("application/json", server.seen().get(0).header("content-type"));
    }

    @Test
    void theCallersKeyIsKeptAndRetriesStopAfterMaxRetries() throws IOException {
        Scripted server = scripted(UNAVAILABLE);
        NotifyKit client = NotifyKit.builder().baseUrl(server.url()).maxRetries(1).build();
        PublishRequest request = PublishRequest.builder().tenantId("acme").target(Target.user("alice"))
                .eventType("ORDER_COMPLETED").durable().idempotencyKey("order-SO123").build();
        ApiException error = assertThrows(ApiException.class, () -> client.publish(request));

        assertEquals(503, error.status());
        assertEquals("unavailable", error.code());
        assertEquals(2, server.seen().size());
        server.seen().forEach(seen -> assertEquals("order-SO123", seen.json().get("idempotency_key")));
    }

    @Test
    void ephemeralIsNeverRetriedAndGetsNoKey() throws IOException {
        Scripted server = scripted(UNAVAILABLE, ACCEPTED);
        NotifyKit client = NotifyKit.builder().baseUrl(server.url()).build();
        PublishRequest request = PublishRequest.builder().tenantId("acme").target(Target.broadcast())
                .eventType("TYPING").build();
        ApiException error = assertThrows(ApiException.class, () -> client.publish(request));

        assertEquals(503, error.status());
        assertEquals(1, server.seen().size());
        assertEquals("{\"tenant_id\":\"acme\",\"target\":{\"type\":\"broadcast\"},\"event_type\":\"TYPING\","
                + "\"delivery_mode\":\"ephemeral\",\"payload\":null}", server.seen().get(0).body());
    }

    @Test
    void aRefusedNotificationIsNotRetried() throws IOException {
        Scripted server = scripted(json(422, "{\"error\":\"invalid_notification\",\"message\":\"event_type is empty\"}"));
        NotifyKit client = NotifyKit.builder().baseUrl(server.url()).build();
        ApiException error = assertThrows(ApiException.class, () -> client.publish(durable()));

        assertEquals(422, error.status());
        assertEquals("invalid_notification", error.code());
        assertEquals("event_type is empty", error.detail());
        assertFalse(error.isRetryable());
        assertEquals(1, server.seen().size());
    }

    @Test
    void retryAfterIsHonoured() throws IOException {
        Scripted server = scripted(json(429, "{\"error\":\"busy\",\"message\":\"slow down\"}", "retry-after", "0.3"),
                ACCEPTED);
        NotifyKit client = NotifyKit.builder().baseUrl(server.url()).build();
        long started = System.nanoTime();
        client.publish(durable());
        assertTrue(Duration.ofNanos(System.nanoTime() - started).toMillis() >= 280, "waited for Retry-After");
        assertEquals(2, server.seen().size());
    }

    @Test
    void retryAfterDates() {
        assertEquals(1500L, NotifyKit.parseRetryAfter(Optional.of("1.5")));
        assertEquals(60_000L, NotifyKit.parseRetryAfter(Optional.of("3600")), "capped");
        assertNull(NotifyKit.parseRetryAfter(Optional.of("soon")));
        assertNull(NotifyKit.parseRetryAfter(Optional.empty()));
        String inTwoSeconds = java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME
                .format(java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC).plusSeconds(2));
        long ms = NotifyKit.parseRetryAfter(Optional.of(inTwoSeconds));
        assertTrue(ms > 0 && ms <= 2_000, String.valueOf(ms));
    }

    @Test
    void aProxysHtmlErrorPageStillBecomesAnApiException() throws IOException {
        Scripted server = scripted(exchange -> {
            byte[] page = "<html>Bad Gateway</html>".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("content-type", "text/html");
            exchange.sendResponseHeaders(502, page.length);
            exchange.getResponseBody().write(page);
            exchange.close();
        });
        NotifyKit client = NotifyKit.builder().baseUrl(server.url()).maxRetries(0).build();
        ApiException error = assertThrows(ApiException.class, () -> client.publish(durable()));
        assertEquals(502, error.status());
        assertEquals("http_502", error.code());
        assertEquals("<html>Bad Gateway</html>", error.detail());
    }

    @Test
    void noAnswerIsAConnectionExceptionAfterRetriesForDurable() throws IOException {
        Scripted server = scripted(NEVER);
        NotifyKit client = NotifyKit.builder().baseUrl(server.url()).timeout(Duration.ofMillis(200)).maxRetries(1)
                .build();
        ConnectionException error = assertThrows(ConnectionException.class, () -> client.publish(durable()));
        assertTrue(error.getMessage().contains("timed out after 200 ms"), error.getMessage());
        assertEquals(2, server.seen().size());

        NotifyKit refused = NotifyKit.builder().baseUrl("http://127.0.0.1:1").maxRetries(0).build();
        assertThrows(ConnectionException.class, () -> refused.publish(durable()));
    }

    @Test
    void interruptingTheCallerCancelsWithoutRetrying() throws Exception {
        Scripted server = scripted(NEVER);
        NotifyKit client = NotifyKit.builder().baseUrl(server.url()).build();
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        AtomicReference<Boolean> interrupted = new AtomicReference<>();
        Thread caller = new Thread(() -> {
            try {
                client.publish(durable());
            } catch (Throwable err) {
                thrown.set(err);
                interrupted.set(Thread.currentThread().isInterrupted());
            }
        });
        caller.start();
        Thread.sleep(150);
        caller.interrupt();
        caller.join(5_000);
        assertInstanceOf(CancellationException.class, thrown.get());
        assertTrue(interrupted.get(), "the interrupt status is kept");
        assertEquals(1, server.seen().size());
    }

    @Test
    void aRejectedTokenIsReplacedOnceByAskingTheProviderAgain() throws IOException {
        Scripted server = scripted(json(401, "{\"error\":\"unauthorized\",\"message\":\"expired\"}"),
                json(200, "{\"unread\":3}"));
        List<Boolean> calls = new CopyOnWriteArrayList<>();
        NotifyKit client = NotifyKit.builder().baseUrl(server.url()).tokenProvider(forceRefresh -> {
            calls.add(forceRefresh);
            return forceRefresh ? "fresh" : "stale";
        }).build();

        assertEquals(3, client.inbox().unreadCount());
        assertEquals(List.of(false, true), calls);
        assertEquals("Bearer stale", server.seen().get(0).header("authorization"));
        assertEquals("Bearer fresh", server.seen().get(1).header("authorization"));
    }

    @Test
    void aStaticTokenRejectedIsFinal() throws IOException {
        Scripted server = scripted(json(401, "{\"error\":\"unauthorized\",\"message\":\"expired\"}"));
        NotifyKit client = NotifyKit.builder().baseUrl(server.url()).token("static").build();
        ApiException error = assertThrows(ApiException.class, () -> client.inbox().unreadCount());
        assertEquals(401, error.status());
        assertEquals(1, server.seen().size());
    }

    @Test
    void devIdentityAndCustomHeaders() throws IOException {
        Scripted server = scripted(json(200, "{\"unread\":0}"));
        NotifyKit client = NotifyKit.builder()
                .baseUrl(server.url() + "/")
                .devIdentity("acme", "alice")
                .header("X-Request-Source", "tests")
                .build();
        client.inbox().unreadCount();
        Seen seen = server.seen().get(0);
        assertEquals("/v1/inbox/unread-count", seen.uri());
        assertEquals("acme", seen.header("x-notifykit-tenant"));
        assertEquals("alice", seen.header("x-notifykit-user"));
        assertEquals("tests", seen.header("x-request-source"));
        assertEquals("notifykit-java/" + NotifyKit.VERSION, seen.header("user-agent"));
        assertNull(seen.header("authorization"));
    }

    @Test
    void inboxQueryDecodingAndIdEncoding() throws IOException {
        String item = "{\"id\":\"n2\",\"cursor\":\"9\",\"type\":\"ORDER_COMPLETED\","
                + "\"created_at\":\"2026-12-01T10:00:00.123456Z\",\"payload\": {\"orderId\": \"SO1\"},\"read\":false}";
        Scripted server = scripted(
                json(200, "{\"items\":[" + item + "],\"next_before\":\"9\"}"),
                exchange -> {
                    exchange.sendResponseHeaders(204, -1);
                    exchange.close();
                },
                json(200, "{\"read_through\":\"9\"}"));
        NotifyKit client = NotifyKit.builder().baseUrl(server.url()).build();

        InboxPage page = client.inbox().list(ListOptions.builder().before("12").limit(1).unread(true).build());
        assertEquals("/v1/inbox?before=12&limit=1&unread=true", server.seen().get(0).uri());
        assertEquals(Optional.of("9"), page.nextBefore());
        InboxItem first = page.items().get(0);
        assertEquals("n2", first.id());
        assertEquals(Optional.of("9"), first.cursor());
        assertEquals("ORDER_COMPLETED", first.type());
        assertEquals(Instant.parse("2026-12-01T10:00:00.123456Z"), first.createdAt());
        assertEquals("{\"orderId\": \"SO1\"}", first.payloadJson(), "byte for byte");
        assertEquals(Map.of("orderId", "SO1"), first.payload());
        assertFalse(first.read());

        client.inbox().markRead("a/b c");
        assertEquals("/v1/inbox/a%2Fb%20c/read", server.seen().get(1).uri());
        assertEquals("POST", server.seen().get(1).method());

        assertEquals("9", client.inbox().markAllRead("9"));
        assertEquals("{\"through\":\"9\"}", server.seen().get(2).body());
    }

    @Test
    void payloadsAsJsonTextAreCheckedAndSentAsIs() {
        PublishRequest request = PublishRequest.builder().tenantId("t").target(Target.users("a", "b"))
                .eventType("X").payloadJson("{ \"raw\" : [1, 2] }").build();
        assertEquals("{\"tenant_id\":\"t\",\"target\":{\"type\":\"users\",\"ids\":[\"a\",\"b\"]},\"event_type\":\"X\","
                + "\"delivery_mode\":\"ephemeral\",\"payload\":{ \"raw\" : [1, 2] }}", request.toJson(null));
        assertThrows(NotifyKitException.class, () -> PublishRequest.builder().payloadJson("{not json"));
        assertThrows(NotifyKitException.class, () -> PublishRequest.builder().payload(new Object()));
    }

    static final Reply NO_CONTENT = exchange -> {
        exchange.sendResponseHeaders(204, -1);
        exchange.close();
    };

    @Test
    void channelsAreEncodedSnakeCase() {
        Map<String, String> data = new java.util.LinkedHashMap<>();
        data.put("orderId", "SO123");
        PublishRequest request = PublishRequest.builder().tenantId("t").target(Target.user("alice"))
                .eventType("X").durable()
                .channels(Channels.ofPush(new PushMessage("Order completed", "On its way", data))
                        .withEmail(EmailMessage.builder().to("alice@example.com").subject("Done")
                                .html("<p>Done</p>").replyTo("help@example.com").build()))
                .build();
        assertEquals("{\"tenant_id\":\"t\",\"target\":{\"type\":\"user\",\"id\":\"alice\"},\"event_type\":\"X\","
                + "\"delivery_mode\":\"durable\",\"idempotency_key\":\"k\",\"payload\":null,\"channels\":{"
                + "\"push\":{\"title\":\"Order completed\",\"body\":\"On its way\",\"data\":{\"orderId\":\"SO123\"}},"
                + "\"email\":{\"to\":[\"alice@example.com\"],\"subject\":\"Done\",\"html\":\"<p>Done</p>\","
                + "\"reply_to\":\"help@example.com\"}}}", request.toJson("k"));
        PublishRequest bare = PublishRequest.builder().tenantId("t").target(Target.user("alice")).eventType("X")
                .durable().channels(Channels.ofPush(new PushMessage("t", "b"))).build();
        assertTrue(bare.toJson(null).endsWith("\"channels\":{\"push\":{\"title\":\"t\",\"body\":\"b\"}}}"),
                "empty data is left out: " + bare.toJson(null));
        assertFalse(durable().toJson(null).contains("channels"));
    }

    @Test
    void devicesPathsMethodsAndUnregister404() throws IOException {
        String devices = "{\"devices\":[{\"platform\":\"fcm\",\"token\":\"tok:en/1\","
                + "\"registered_at\":\"2026-12-01T10:00:00.5Z\"},"
                + "{\"platform\":\"apns\",\"token\":\"a1b2\",\"registered_at\":\"2026-12-01T10:00:01Z\"}]}";
        Scripted server = scripted(UNAVAILABLE, NO_CONTENT, NO_CONTENT,
                json(404, "{\"error\":\"not_found\",\"message\":\"no such device for this user\"}"),
                json(200, devices),
                json(501, "{\"error\":\"not_enabled\",\"message\":\"external delivery is not enabled\"}"));
        NotifyKit client = NotifyKit.builder().baseUrl(server.url()).devIdentity("acme", "alice").build();

        client.devices().register("fcm", "tok:en/1");
        assertEquals(List.of("PUT /v1/devices", "PUT /v1/devices"),
                server.seen().stream().map(seen -> seen.method() + " " + seen.uri()).toList(), "retried");
        assertEquals(Map.of("platform", "fcm", "token", "tok:en/1"), server.seen().get(1).json());

        assertTrue(client.devices().unregister("fcm", "tok:en/1"));
        assertEquals("DELETE", server.seen().get(2).method());
        assertEquals("/v1/devices/fcm/tok%3Aen%2F1", server.seen().get(2).uri());
        assertFalse(client.devices().unregister("fcm", "tok:en/1"));

        assertEquals(List.of(new Device("fcm", "tok:en/1", Instant.parse("2026-12-01T10:00:00.5Z")),
                new Device("apns", "a1b2", Instant.parse("2026-12-01T10:00:01Z"))), client.devices().list());
        assertEquals("/v1/devices", server.seen().get(4).uri());

        ApiException notEnabled = assertThrows(ApiException.class, () -> client.devices().unregister("fcm", "x"));
        assertEquals(501, notEnabled.status(), "only 404 means false");
        assertEquals("not_enabled", notEnabled.code());
    }

    @Test
    void deliveryReportDecodingAnd404() throws IOException {
        String report = "{\"dispatching\":false,\"deliveries\":["
                + "{\"channel\":\"push\",\"destination\":\"fcm:…-phone\",\"recipient\":\"alice\",\"state\":\"delivered\","
                + "\"attempts\":1,\"delivered_at\":\"2026-12-01T10:00:02Z\"},"
                + "{\"channel\":\"webhook\",\"destination\":\"billing\",\"state\":\"pending\",\"attempts\":2,"
                + "\"last_error\":\"503 Service Unavailable\",\"next_attempt_at\":\"2026-12-01T10:00:30.25+07:00\"}]}";
        Scripted server = scripted(json(200, report), json(404, "{\"error\":\"not_found\",\"message\":\"no such\"}"));
        NotifyKit client = NotifyKit.builder().baseUrl(server.url()).token("service").build();

        DeliveryReport decoded = client.deliveryReport("acme", "n/1").orElseThrow();
        assertEquals("/v1/notifications/n%2F1/deliveries?tenant_id=acme", server.seen().get(0).uri());
        assertFalse(decoded.dispatching());
        assertEquals(List.of(
                new DeliveryStatus("push", "fcm:…-phone", DeliveryState.DELIVERED, 1, "alice", null, null,
                        Instant.parse("2026-12-01T10:00:02Z")),
                new DeliveryStatus("webhook", "billing", DeliveryState.PENDING, 2, null, "503 Service Unavailable",
                        Instant.parse("2026-12-01T03:00:30.25Z"), null)), decoded.deliveries());
        DeliveryStatus pending = decoded.deliveries().get(1);
        assertEquals(Optional.of("503 Service Unavailable"), pending.lastError());
        assertEquals(Optional.empty(), pending.recipient());

        assertEquals(Optional.empty(), client.deliveryReport("acme", "unknown"));
    }

    static final String ENDPOINT = "{\"id\":\"wh_0123\",\"url\":\"https://hooks.example.com/a\","
            + "\"description\":\"orders\",\"event_types\":[\"ORDER_*\"],\"enabled\":true,"
            + "\"created_at\":\"2026-12-01T10:00:00Z\",\"updated_at\":\"2026-12-01T10:00:01.5Z\"";
    static final Reply ENDPOINT_NOT_FOUND =
            json(404, "{\"error\":\"not_found\",\"message\":\"no such webhook endpoint in this tenant\"}");

    @Test
    void webhookBodiesPathsAnd404s() throws IOException {
        String rotated = ENDPOINT + ",\"previous_secret_expires_at\":\"2026-12-02T10:00:00Z\",\"secret\":\"whsec_new\"}";
        Scripted server = scripted(
                json(201, ENDPOINT + ",\"secret\":\"whsec_abc\"}"),
                json(200, "{\"endpoints\":[" + ENDPOINT + "}]}"),
                json(200, ENDPOINT + "}"),
                ENDPOINT_NOT_FOUND,
                json(200, ENDPOINT.replace("\"enabled\":true", "\"enabled\":false") + "}"),
                ENDPOINT_NOT_FOUND,
                NO_CONTENT,
                ENDPOINT_NOT_FOUND,
                json(200, rotated),
                json(200, rotated),
                ENDPOINT_NOT_FOUND);
        Webhooks hooks = NotifyKit.builder().baseUrl(server.url()).token("service").build().webhooks();

        WebhookEndpoint created = hooks.create("acme", WebhookEndpointCreate.builder()
                .url("https://hooks.example.com/a").eventTypes("ORDER_*").build());
        assertEquals(new WebhookEndpoint("wh_0123", "https://hooks.example.com/a", "orders", List.of("ORDER_*"), true,
                Instant.parse("2026-12-01T10:00:00Z"), Instant.parse("2026-12-01T10:00:01.5Z"), null, "whsec_abc"),
                created);
        assertEquals(Optional.of("whsec_abc"), created.secret());
        assertFalse(created.toString().contains("whsec_abc"), "secrets stay out of logs: " + created);

        List<WebhookEndpoint> listed = hooks.list("acme");
        assertEquals(List.of("wh_0123"), listed.stream().map(WebhookEndpoint::id).toList());
        assertEquals(Optional.empty(), listed.get(0).secret());
        assertEquals("https://hooks.example.com/a", hooks.get("acme", "wh_0123").orElseThrow().url());
        assertEquals(Optional.empty(), hooks.get("acme", "wh/../x"));
        assertFalse(hooks.update("acme", "wh_0123", WebhookEndpointUpdate.builder().enabled(false).build())
                .orElseThrow().enabled());
        assertEquals(Optional.empty(),
                hooks.update("acme", "wh_gone", WebhookEndpointUpdate.builder().description("x").build()));
        assertTrue(hooks.delete("acme", "wh_0123"));
        assertFalse(hooks.delete("acme", "wh_0123"));
        WebhookEndpoint again = hooks.rotateSecret("acme", "wh_0123", Duration.ofMinutes(1)).orElseThrow();
        assertEquals(Optional.of("whsec_new"), again.secret());
        assertEquals(Optional.of(Instant.parse("2026-12-02T10:00:00Z")), again.previousSecretExpiresAt());
        hooks.rotateSecret("acme", "wh_0123");
        assertEquals(Optional.empty(), hooks.rotateSecret("acme", "wh_gone"));

        assertEquals(List.of(
                "POST /v1/webhooks?tenant_id=acme {\"url\":\"https://hooks.example.com/a\",\"event_types\":[\"ORDER_*\"]}",
                "GET /v1/webhooks?tenant_id=acme ",
                "GET /v1/webhooks/wh_0123?tenant_id=acme ",
                "GET /v1/webhooks/wh%2F..%2Fx?tenant_id=acme ",
                "PATCH /v1/webhooks/wh_0123?tenant_id=acme {\"enabled\":false}",
                "PATCH /v1/webhooks/wh_gone?tenant_id=acme {\"description\":\"x\"}",
                "DELETE /v1/webhooks/wh_0123?tenant_id=acme ",
                "DELETE /v1/webhooks/wh_0123?tenant_id=acme ",
                "POST /v1/webhooks/wh_0123/rotate-secret?tenant_id=acme {\"grace_secs\":60}",
                "POST /v1/webhooks/wh_0123/rotate-secret?tenant_id=acme {}",
                "POST /v1/webhooks/wh_gone/rotate-secret?tenant_id=acme {}"),
                server.seen().stream().map(seen -> seen.method() + " " + seen.uri() + " " + seen.body()).toList());
        assertEquals("Bearer service", server.seen().get(0).header("authorization"));
        assertEquals("application/json", server.seen().get(0).header("content-type"));
    }

    @Test
    void webhookCreateAndRotateAreNotRetriedButListIs() throws IOException {
        Scripted server = scripted(UNAVAILABLE);
        Webhooks hooks = NotifyKit.builder().baseUrl(server.url()).maxRetries(2).build().webhooks();
        ApiException create = assertThrows(ApiException.class,
                () -> hooks.create("acme", WebhookEndpointCreate.builder().url("https://hooks.example.com/a").build()));
        assertEquals(503, create.status());
        assertEquals(1, server.seen().size(), "a repeat would create a second endpoint");
        ApiException rotate = assertThrows(ApiException.class, () -> hooks.rotateSecret("acme", "wh_1"));
        assertEquals(503, rotate.status());
        assertEquals(2, server.seen().size(), "a repeat would replace the secret again");

        Scripted flaky = scripted(UNAVAILABLE, json(200, "{\"endpoints\":[]}"));
        Webhooks retried = NotifyKit.builder().baseUrl(flaky.url()).maxRetries(2).build().webhooks();
        assertEquals(List.of(), retried.list("acme"));
        assertEquals(2, flaky.seen().size(), "retried");
    }

    @Test
    void webhookErrorsSurfaceAndOnly404IsEmpty() throws IOException {
        Scripted server = scripted(
                json(422, "{\"error\":\"invalid_endpoint\",\"message\":\"url must use https\"}"),
                json(409, "{\"error\":\"limit_reached\",\"message\":\"this tenant already has 20\"}"),
                json(403, "{\"error\":\"forbidden_tenant\",\"message\":\"not allowed\"}"));
        Webhooks hooks = NotifyKit.builder().baseUrl(server.url()).build().webhooks();
        WebhookEndpointCreate http = WebhookEndpointCreate.builder().url("http://x").build();
        ApiException invalid = assertThrows(ApiException.class, () -> hooks.create("acme", http));
        assertEquals(List.of("422", "invalid_endpoint"), List.of(String.valueOf(invalid.status()), invalid.code()));
        ApiException limit = assertThrows(ApiException.class, () -> hooks.create("acme", http));
        assertEquals(List.of("409", "limit_reached"), List.of(String.valueOf(limit.status()), limit.code()));
        ApiException forbidden = assertThrows(ApiException.class, () -> hooks.get("other", "wh_1"));
        assertEquals(403, forbidden.status(), "only 404 means empty");
    }
}
