package io.notifykit.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.math.BigInteger;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The shared conformance scenarios (sdks/README.md) against real servers. Run through the
 * harness, which starts them: {@code python3 ../harness/run.py -- mvn test}. Skipped otherwise.
 */
class ConformanceTest {
    private static final String DEV_URL = System.getenv("NOTIFYKIT_TEST_URL");
    private static final String JWT_URL = System.getenv("NOTIFYKIT_TEST_JWT_URL");
    private static final String CONTROL = System.getenv("NOTIFYKIT_TEST_CONTROL");
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private final List<Subscription> subscriptions = new ArrayList<>();
    private final List<String> proxies = new ArrayList<>();

    @BeforeAll
    static void needsTheHarness() {
        assumeTrue(DEV_URL != null && JWT_URL != null && CONTROL != null,
                "needs the harness: python3 ../harness/run.py -- mvn test");
    }

    @AfterEach
    void cleanUp() throws Exception {
        subscriptions.forEach(Subscription::close);
        for (String id : proxies) {
            control("DELETE", "/proxies/" + id, null);
        }
    }

    // ------------------------------------------------------------------ helpers

    private static Object control(String method, String path, Object body) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(URI.create(CONTROL + path))
                .method(method, body == null
                        ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(Json.write(body)))
                .build();
        HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        assertTrue(response.statusCode() < 300, "control " + method + " " + path + ": " + response.statusCode());
        return response.statusCode() == 204 ? null : Json.parse(response.body());
    }

    private static String mint(Map<String, Object> claims) {
        try {
            return (String) ((Map<?, ?>) control("POST", "/token", claims)).get("token");
        } catch (IOException | InterruptedException err) {
            throw new IllegalStateException(err);
        }
    }

    private static String userToken(Ids ids, int ttlSecs) {
        return mint(Map.of("sub", ids.user, "tenant_id", ids.tenant, "ttl_secs", ttlSecs));
    }

    private static String serviceToken(String tenant) {
        return mint(Map.of("sub", "billing-service", "tenant_id", tenant, "scope", "notifykit:publish"));
    }

    private final class Proxy {
        final String id;
        final String url;

        Proxy(String upstream) throws Exception {
            Map<?, ?> created = (Map<?, ?>) control("POST", "/proxies", Map.of("upstream", upstream));
            id = (String) created.get("id");
            url = (String) created.get("url");
            proxies.add(id);
        }

        void cut() throws Exception {
            control("POST", "/proxies/" + id + "/cut", null);
        }

        void freeze() throws Exception {
            control("POST", "/proxies/" + id + "/freeze", null);
        }

        long total() throws Exception {
            return ((Number) ((Map<?, ?>) control("GET", "/proxies/" + id, null)).get("total")).longValue();
        }
    }

    /** A fresh tenant and user per test, so tests can't see each other's notifications. */
    record Ids(String tenant, String user) {
        static Ids fresh() {
            String suffix = UUID.randomUUID().toString().substring(0, 8);
            return new Ids("t-" + suffix, "u-" + suffix);
        }
    }

    private static NotifyKit publisher() {
        return NotifyKit.builder().baseUrl(DEV_URL).build();
    }

    private static NotifyKit devClient(String url, Ids ids) {
        return NotifyKit.builder().baseUrl(url).devIdentity(ids.tenant, ids.user).build();
    }

    private static PublishRequest durable(Ids ids, Object payload) {
        return PublishRequest.builder().tenantId(ids.tenant).target(Target.user(ids.user))
                .eventType("ORDER_COMPLETED").durable().payload(payload).build();
    }

    private static Map<String, Object> n(int n) {
        return Map.of("n", n);
    }

    /** Records everything a subscription reports, and waits for it. */
    private final class Recorder implements SubscriptionListener {
        final List<Notification> notifications = new CopyOnWriteArrayList<>();
        final List<OpenInfo> opens = new CopyOnWriteArrayList<>();
        final List<ReconnectInfo> reconnects = new CopyOnWriteArrayList<>();
        final List<Optional<NotifyKitException>> closes = new CopyOnWriteArrayList<>();
        Subscription subscription;

        Recorder start(NotifyKit client, SubscribeOptions options) {
            subscription = client.subscribe(options, this);
            subscriptions.add(subscription);
            return this;
        }

        Recorder start(NotifyKit client) {
            return start(client, SubscribeOptions.defaults());
        }

        @Override
        public void onNotification(Notification notification) {
            notifications.add(notification);
            wake();
        }

        @Override
        public void onOpen(OpenInfo info) {
            opens.add(info);
            wake();
        }

        @Override
        public void onReconnecting(ReconnectInfo info) {
            reconnects.add(info);
            wake();
        }

        @Override
        public void onClose(NotifyKitException error) {
            closes.add(Optional.ofNullable(error));
            wake();
        }

        private synchronized void wake() {
            notifyAll();
        }

        synchronized void until(String what, Predicate<Recorder> done) throws InterruptedException {
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (!done.test(this)) {
                long left = Duration.ofNanos(deadline - System.nanoTime()).toMillis();
                if (left <= 0) {
                    throw new AssertionError("timed out waiting for " + what + "; got " + summary());
                }
                wait(left);
            }
        }

        void opened(int count) throws InterruptedException {
            until(count + " open(s)", r -> r.opens.size() >= count);
        }

        void received(int count) throws InterruptedException {
            until(count + " notification(s)", r -> r.notifications.size() >= count);
        }

        List<Object> payloads() {
            return notifications.stream().map(Notification::payload).collect(Collectors.toList());
        }

        String summary() {
            return "payloads=" + payloads() + " opens=" + opens + " reconnects="
                    + reconnects.stream().map(r -> r.error().getMessage()).collect(Collectors.toList())
                    + " closes=" + closes;
        }
    }

    // ------------------------------------------------------------------ publish

    @Test
    @DisplayName("C1 durable publish returns a receipt; the same key is a duplicate")
    void c1() {
        Ids ids = Ids.fresh();
        PublishRequest.Builder request = PublishRequest.builder().tenantId(ids.tenant).target(Target.user(ids.user))
                .eventType("ORDER_COMPLETED").durable().idempotencyKey("order-1");
        Receipt first = publisher().publish(request.payload(n(1)).build());
        assertFalse(first.id().isEmpty());
        assertTrue(first.cursor().isPresent());
        assertFalse(first.duplicate());

        Receipt again = publisher().publish(request.payload(n(2)).build());
        assertEquals(new Receipt(first.id(), first.cursor().get(), true), again);
    }

    @Test
    @DisplayName("C2 ephemeral publish has no cursor")
    void c2() {
        Ids ids = Ids.fresh();
        Receipt receipt = publisher().publish(PublishRequest.builder().tenantId(ids.tenant)
                .target(Target.broadcast()).eventType("TYPING").build());
        assertFalse(receipt.id().isEmpty());
        assertEquals(Optional.empty(), receipt.cursor());
        assertFalse(receipt.duplicate());
    }

    @Test
    @DisplayName("C3 an invalid notification is an ApiException 422")
    void c3() {
        Ids ids = Ids.fresh();
        ApiException error = assertThrows(ApiException.class, () -> publisher().publish(PublishRequest.builder()
                .tenantId(ids.tenant).target(Target.user(ids.user)).eventType("").build()));
        assertEquals(422, error.status());
        assertEquals("invalid_notification", error.code());
    }

    // ------------------------------------------------------------------ streams

    @Test
    @DisplayName("C4 live notifications arrive in order, payloads intact")
    void c4() throws Exception {
        Ids ids = Ids.fresh();
        Recorder recorder = new Recorder().start(devClient(DEV_URL, ids));
        recorder.opened(1);

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("text", "héllo \"quoted\" ✓ 🎉\n");
        payload.put("n", 12345678901L);
        payload.put("big", new BigInteger("123456789012345678901234567890"));
        payload.put("f", 1.5);
        payload.put("nested", Map.of("list", Arrays.asList(1, null, true)));
        Receipt receipt = publisher().publish(durable(ids, payload));
        publisher().publish(PublishRequest.builder().tenantId(ids.tenant)
                .target(Target.users(ids.user, "someone-else")).eventType("TYPING")
                .payload(Map.of("typing", true)).build());
        recorder.received(2);

        Notification first = recorder.notifications.get(0);
        Notification second = recorder.notifications.get(1);
        assertEquals(receipt.id(), first.id());
        assertEquals(receipt.cursor(), first.cursor());
        assertEquals("ORDER_COMPLETED", first.type());
        assertEquals(payload, first.payload());
        assertEquals(payload, Json.parse(first.payloadJson()));
        assertTrue(Duration.between(first.createdAt(), Instant.now()).abs().toSeconds() < 60);
        assertEquals("TYPING", second.type());
        assertEquals(Optional.empty(), second.cursor(), "ephemeral: no cursor");
        assertEquals(receipt.cursor(), recorder.subscription.cursor(), "ephemeral notifications don't move the cursor");
    }

    @Test
    @DisplayName("C5 a new subscription resumes after a saved cursor")
    void c5() throws Exception {
        Ids ids = Ids.fresh();
        NotifyKit client = devClient(DEV_URL, ids);

        // Saved before any notification: the stream's starting position.
        Recorder first = new Recorder().start(client);
        first.opened(1);
        String position = first.subscription.cursor().orElseThrow();
        assertEquals(position, first.opens.get(0).position());
        first.subscription.close();

        publisher().publish(durable(ids, n(1)));
        Recorder second = new Recorder().start(client, SubscribeOptions.builder().cursor(position).build());
        second.received(1);
        assertEquals(Optional.of(position), second.opens.get(0).resumedFrom());
        assertEquals(List.of(n(1)), second.payloads());
        String saved = second.subscription.cursor().orElseThrow();
        second.subscription.close();

        publisher().publish(durable(ids, n(2)));
        publisher().publish(durable(ids, n(3)));
        Recorder third = new Recorder().start(client, SubscribeOptions.builder().cursor(saved).build());
        third.received(2);
        Thread.sleep(300);
        assertEquals(List.of(n(2), n(3)), third.payloads(), "exactly what was missed");
    }

    @Test
    @DisplayName("C6 after the connection drops, it reconnects and replays what was missed")
    void c6() throws Exception {
        Ids ids = Ids.fresh();
        Proxy link = new Proxy("dev");
        Recorder recorder = new Recorder().start(devClient(link.url, ids));
        recorder.opened(1);
        publisher().publish(durable(ids, n(1)));
        recorder.received(1);

        link.cut();
        publisher().publish(durable(ids, n(2)));
        recorder.opened(2);
        publisher().publish(durable(ids, n(3)));
        recorder.received(3);
        Thread.sleep(300);

        assertEquals(List.of(n(1), n(2), n(3)), recorder.payloads());
        assertInstanceOf(ConnectionException.class, recorder.reconnects.get(0).error());
        assertEquals(recorder.notifications.get(0).cursor(), recorder.opens.get(1).resumedFrom());
        assertTrue(link.total() >= 2);
    }

    @Test
    @DisplayName("C7 a silent connection is detected by the idle timeout")
    void c7() throws Exception {
        Ids ids = Ids.fresh();
        Proxy link = new Proxy("dev");
        // The harness's servers send a heartbeat every second.
        Recorder recorder = new Recorder().start(devClient(link.url, ids),
                SubscribeOptions.builder().idleTimeout(Duration.ofMillis(2_500)).build());
        recorder.opened(1);

        link.freeze();
        publisher().publish(durable(ids, n(1)));
        recorder.received(1);

        assertEquals(2, recorder.opens.size());
        assertTrue(recorder.reconnects.get(0).error().getMessage().contains("no data for 2500 ms"),
                recorder.reconnects.get(0).error().getMessage());
    }

    @Test
    @DisplayName("C8 a cursor the server rejects: restart from now, reported")
    void c8() throws Exception {
        Ids ids = Ids.fresh();
        Recorder recorder = new Recorder().start(devClient(DEV_URL, ids),
                SubscribeOptions.builder().cursor("not-a-cursor").build());
        recorder.opened(1);

        ApiException rejected = assertInstanceOf(ApiException.class, recorder.reconnects.get(0).error());
        assertEquals(400, rejected.status());
        assertEquals("invalid_last_event_id", rejected.code());
        assertEquals(Optional.empty(), recorder.opens.get(0).resumedFrom());

        publisher().publish(durable(ids, n(1)));
        recorder.received(1);
    }

    @Test
    @DisplayName("C9 close() stops delivery and reports once, without an error")
    void c9() throws Exception {
        Ids ids = Ids.fresh();
        Recorder recorder = new Recorder().start(devClient(DEV_URL, ids));
        recorder.opened(1);
        recorder.subscription.close();
        recorder.subscription.close();
        assertTrue(recorder.subscription.isClosed());
        publisher().publish(durable(ids, n(1)));
        Thread.sleep(300);
        assertEquals(List.of(), recorder.notifications);
        assertEquals(List.of(Optional.empty()), recorder.closes);
    }

    // ------------------------------------------------------------------ inbox

    @Test
    @DisplayName("C10 pages, unread count, mark read, mark all read")
    void c10() {
        Ids ids = Ids.fresh();
        NotifyKit client = devClient(DEV_URL, ids);
        List<Receipt> receipts = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            receipts.add(publisher().publish(durable(ids, n(i))));
        }
        publisher().publish(PublishRequest.builder().tenantId(ids.tenant).target(Target.user(ids.user))
                .eventType("TYPING").build()); // not stored

        InboxPage page = client.inbox().list(ListOptions.builder().limit(2).build());
        assertEquals(List.of(receipts.get(2).id(), receipts.get(1).id()), ids(page));
        assertEquals(List.of(n(3), n(2)), page.items().stream().map(Notification::payload).collect(Collectors.toList()));
        assertTrue(page.items().stream().noneMatch(InboxItem::read));
        String before = page.nextBefore().orElseThrow();
        InboxPage last = client.inbox().list(ListOptions.builder().limit(2).before(before).build());
        assertEquals(List.of(receipts.get(0).id()), ids(last));
        assertEquals(Optional.empty(), last.nextBefore());
        assertEquals(3, client.inbox().unreadCount());

        client.inbox().markRead(receipts.get(0).id());
        client.inbox().markRead(receipts.get(0).id()); // idempotent
        assertEquals(2, client.inbox().unreadCount());
        assertEquals(List.of(receipts.get(2).id(), receipts.get(1).id()),
                ids(client.inbox().list(ListOptions.builder().unread(true).build())));

        ApiException missing = assertThrows(ApiException.class,
                () -> client.inbox().markRead("01900000-0000-7000-8000-000000000000"));
        assertEquals(404, missing.status());
        assertEquals("not_found", missing.code());

        String second = receipts.get(1).cursor().orElseThrow();
        assertEquals(second, client.inbox().markAllRead(second));
        assertEquals(1, client.inbox().unreadCount());
        // The store's head: with the memory store, whose cursors are shared by all tenants,
        // possibly another tenant's under concurrent tests.
        assertFalse(client.inbox().markAllRead().isEmpty());
        assertEquals(0, client.inbox().unreadCount());
    }

    private static List<String> ids(InboxPage page) {
        return page.items().stream().map(Notification::id).collect(Collectors.toList());
    }

    // ------------------------------------------------------------------ JWT

    @Test
    @DisplayName("C11 publishing needs a service token for the tenant")
    void c11() {
        Ids ids = Ids.fresh();
        NotifyKit client = NotifyKit.builder().baseUrl(JWT_URL).token(serviceToken(ids.tenant)).build();
        assertFalse(client.publish(durable(ids, n(1))).duplicate());

        Ids other = new Ids(ids.tenant + "-other", ids.user);
        ApiException forbidden = assertThrows(ApiException.class, () -> client.publish(durable(other, n(1))));
        assertEquals(403, forbidden.status());
        assertEquals("forbidden_tenant", forbidden.code());

        NotifyKit anonymous = NotifyKit.builder().baseUrl(JWT_URL).build();
        ApiException unauthorized = assertThrows(ApiException.class, () -> anonymous.publish(durable(ids, n(1))));
        assertEquals(401, unauthorized.status());
        assertEquals("unauthorized", unauthorized.code());
    }

    @Test
    @DisplayName("C12 streams and inboxes with a user token")
    void c12() throws Exception {
        Ids ids = Ids.fresh();
        NotifyKit user = NotifyKit.builder().baseUrl(JWT_URL).tokenProvider(force -> userToken(ids, 300)).build();
        Recorder recorder = new Recorder().start(user);
        recorder.opened(1);
        NotifyKit sender = NotifyKit.builder().baseUrl(JWT_URL).token(serviceToken(ids.tenant)).build();
        sender.publish(durable(ids, n(1)));
        recorder.received(1);
        assertEquals(1, user.inbox().list().items().size());
    }

    @Test
    @DisplayName("C13 an expiring token is replaced and the stream resumes without gaps")
    void c13() throws Exception {
        Ids ids = Ids.fresh();
        List<Boolean> calls = new CopyOnWriteArrayList<>();
        NotifyKit user = NotifyKit.builder().baseUrl(JWT_URL).tokenProvider(force -> {
            calls.add(force);
            return userToken(ids, 2);
        }).build();
        Recorder recorder = new Recorder().start(user);
        recorder.opened(1);
        NotifyKit sender = NotifyKit.builder().baseUrl(JWT_URL).token(serviceToken(ids.tenant)).build();
        sender.publish(durable(ids, n(1)));
        recorder.received(1);

        // The server ends the stream at expiry; the client gets a new token.
        recorder.opened(2);
        sender.publish(durable(ids, n(2)));
        recorder.received(2);
        Thread.sleep(300);

        assertEquals(List.of(n(1), n(2)), recorder.payloads());
        assertEquals(recorder.notifications.get(0).cursor(), recorder.opens.get(1).resumedFrom());
        assertEquals(List.of(false, true), calls.subList(0, 2));
        assertTrue(recorder.reconnects.get(0).error().getMessage().contains("expired"));
    }

    @Test
    @DisplayName("C14 a token the server keeps rejecting ends the subscription")
    void c14() throws Exception {
        List<Boolean> calls = new CopyOnWriteArrayList<>();
        NotifyKit user = NotifyKit.builder().baseUrl(JWT_URL).tokenProvider(force -> {
            calls.add(force);
            return "not-a-jwt";
        }).build();
        Recorder recorder = new Recorder().start(user);
        recorder.until("close", r -> !r.closes.isEmpty());

        ApiException error = assertInstanceOf(ApiException.class, recorder.closes.get(0).orElse(null));
        assertEquals(401, error.status());
        assertEquals(List.of(false, true), calls, "asked for a fresh token once");
        assertEquals(List.of(), recorder.opens);
        assertTrue(recorder.subscription.isClosed());
    }

    @Test
    @DisplayName("C15 a request with a rejected token is retried once with a fresh one")
    void c15() {
        Ids ids = Ids.fresh();
        List<Boolean> calls = new CopyOnWriteArrayList<>();
        NotifyKit client = NotifyKit.builder().baseUrl(JWT_URL).tokenProvider(force -> {
            calls.add(force);
            return force ? userToken(ids, 300) : "stale";
        }).build();
        assertEquals(0, client.inbox().unreadCount());
        assertEquals(List.of(false, true), calls);
    }

    // ------------------------------------------------------------------ external delivery

    @Test
    @DisplayName("C17 a subscribed webhook receives durable notifications")
    void c17() throws Exception {
        Ids ids = Ids.fresh();
        NotifyKit publisher = publisher();
        Map<String, Object> payload = Map.of("orderId", "SO123", "n", 1);
        Receipt receipt = publisher.publish(PublishRequest.builder().tenantId(ids.tenant).target(Target.user(ids.user))
                .eventType("WEBHOOK_ORDER").durable().payload(payload).build());
        long deadline = System.nanoTime() + WAIT.toNanos();
        DeliveryReport report;
        while (true) {
            report = publisher.deliveryReport(ids.tenant, receipt.id()).orElseThrow();
            if (!report.dispatching() && !report.deliveries().isEmpty()
                    && report.deliveries().get(0).state() == DeliveryState.DELIVERED) {
                break;
            }
            assertTrue(System.nanoTime() < deadline, "not delivered: " + report);
            Thread.sleep(50);
        }
        DeliveryStatus delivery = report.deliveries().get(0);
        assertEquals(List.of("webhook", "sdk-tests", "1"),
                List.of(delivery.channel(), delivery.destination(), String.valueOf(delivery.attempts())));
        assertTrue(delivery.deliveredAt().isPresent());
        assertTrue(delivery.lastError().isEmpty());

        List<?> received = (List<?>) control("GET", "/hooks?id=" + receipt.id(), null);
        assertEquals(1, received.size(), "received once: " + received);
        Map<?, ?> hook = (Map<?, ?>) received.get(0);
        assertEquals(1, ((Number) hook.get("attempt")).intValue());
        assertEquals(Boolean.TRUE, hook.get("signature_valid"));
        assertEquals(payload, ((Map<?, ?>) hook.get("body")).get("payload"));

        Receipt unsubscribed = publisher.publish(durable(ids, n(2)));
        DeliveryReport none = publisher.deliveryReport(ids.tenant, unsubscribed.id()).orElseThrow();
        assertFalse(none.dispatching());
        assertEquals(List.of(), none.deliveries());
    }

    @Test
    @DisplayName("C18 devices: register, list, unregister")
    void c18() {
        Ids ids = Ids.fresh();
        Devices devices = devClient(DEV_URL, ids).devices();
        devices.register("fcm", "fcm:token/1");
        devices.register("apns", "a1b2c3");
        List<String> both = List.of("fcm fcm:token/1", "apns a1b2c3");
        assertEquals(both, devices.list().stream().map(d -> d.platform() + " " + d.token()).toList(), "oldest first");
        devices.register("fcm", "fcm:token/1");
        assertEquals(both.stream().sorted().toList(),
                devices.list().stream().map(d -> d.platform() + " " + d.token()).sorted().toList(),
                "registering again adds nothing");
        assertTrue(devices.unregister("fcm", "fcm:token/1"));
        assertFalse(devices.unregister("fcm", "fcm:token/1"));
        assertEquals(List.of("a1b2c3"), devices.list().stream().map(Device::token).toList());
        ApiException invalid = assertThrows(ApiException.class, () -> devices.register("sms", "x"));
        assertEquals(List.of("422", "invalid_device"), List.of(String.valueOf(invalid.status()), invalid.code()));
    }

    @Test
    @DisplayName("C19 channel requests are checked")
    void c19() {
        Ids ids = Ids.fresh();
        Channels push = Channels.ofPush(new PushMessage("Order completed", "SO123"));
        ApiException ephemeral = assertThrows(ApiException.class, () -> publisher().publish(PublishRequest.builder()
                .tenantId(ids.tenant).target(Target.user(ids.user)).eventType("X").channels(push).build()));
        assertEquals(List.of("422", "invalid_notification"),
                List.of(String.valueOf(ephemeral.status()), ephemeral.code()));
        ApiException unavailable = assertThrows(ApiException.class, () -> publisher().publish(PublishRequest.builder()
                .tenantId(ids.tenant).target(Target.user(ids.user)).eventType("X").durable().channels(push).build()));
        assertEquals(List.of("422", "channel_unavailable"),
                List.of(String.valueOf(unavailable.status()), unavailable.code()));
    }

    @Test
    @DisplayName("C20 delivery reports: unknown ids, other tenants")
    void c20() {
        Ids ids = Ids.fresh();
        assertEquals(Optional.empty(), publisher().deliveryReport(ids.tenant, "01900000-0000-7000-8000-000000000000"));
        NotifyKit sender = NotifyKit.builder().baseUrl(JWT_URL).token(serviceToken(ids.tenant)).build();
        Receipt receipt = sender.publish(durable(ids, n(1)));
        ApiException forbidden = assertThrows(ApiException.class,
                () -> sender.deliveryReport(ids.tenant + "-other", receipt.id()));
        assertEquals(List.of("403", "forbidden_tenant"), List.of(String.valueOf(forbidden.status()), forbidden.code()));
    }

    @Test
    @DisplayName("C21 webhook endpoints")
    void c21() throws Exception {
        Ids ids = Ids.fresh();
        NotifyKit publisher = publisher();
        Webhooks hooks = publisher.webhooks();
        String path = "tenant-" + UUID.randomUUID().toString().substring(0, 12);
        String url = CONTROL + "/hooks/" + path;
        WebhookEndpoint endpoint = hooks.create(ids.tenant, WebhookEndpointCreate.builder()
                .url(url).description("orders").eventTypes("WEBHOOK_*").build());
        assertTrue(endpoint.id().startsWith("wh_"), endpoint.id());
        String secret = endpoint.secret().orElseThrow();
        assertTrue(secret.startsWith("whsec_"));
        assertEquals(List.of(url, "orders", "[WEBHOOK_*]", "true"), List.of(endpoint.url(), endpoint.description(),
                endpoint.eventTypes().toString(), String.valueOf(endpoint.enabled())));
        control("PUT", "/hook-secrets/" + path, Map.of("secret", secret));

        Map<String, Object> payload = Map.of("orderId", "SO123");
        Receipt receipt = publisher.publish(PublishRequest.builder().tenantId(ids.tenant).target(Target.user(ids.user))
                .eventType("WEBHOOK_ORDER").durable().payload(payload).build());
        long deadline = System.nanoTime() + WAIT.toNanos();
        DeliveryStatus delivery;
        while (true) {
            DeliveryReport report = publisher.deliveryReport(ids.tenant, receipt.id()).orElseThrow();
            delivery = report.deliveries().stream().filter(d -> d.destination().equals(endpoint.id())).findFirst()
                    .orElse(null);
            if (delivery != null && delivery.state() == DeliveryState.DELIVERED) {
                break;
            }
            assertTrue(System.nanoTime() < deadline, "not delivered: " + report);
            Thread.sleep(50);
        }
        assertEquals(List.of("webhook", "1"), List.of(delivery.channel(), String.valueOf(delivery.attempts())));
        List<?> received = ((List<?>) control("GET", "/hooks?id=" + receipt.id(), null)).stream()
                .filter(hook -> path.equals(((Map<?, ?>) hook).get("path"))).toList();
        assertEquals(1, received.size(), "received once: " + received);
        Map<?, ?> hook = (Map<?, ?>) received.get(0);
        assertEquals(1, ((Number) hook.get("attempt")).intValue());
        assertEquals(Boolean.TRUE, hook.get("signature_valid"));
        assertEquals(payload, ((Map<?, ?>) hook.get("body")).get("payload"));

        WebhookEndpoint withoutSecret = new WebhookEndpoint(endpoint.id(), endpoint.url(), endpoint.description(),
                endpoint.eventTypes(), endpoint.enabled(), endpoint.createdAt(), endpoint.updatedAt(), null, null);
        assertEquals(List.of(withoutSecret), hooks.list(ids.tenant), "no secrets in lists");
        assertEquals(Optional.of(withoutSecret), hooks.get(ids.tenant, endpoint.id()));
        WebhookEndpoint disabled = hooks.update(ids.tenant, endpoint.id(),
                WebhookEndpointUpdate.builder().enabled(false).build()).orElseThrow();
        assertEquals(endpoint.id(), disabled.id());
        assertFalse(disabled.enabled());
        assertEquals(Optional.empty(), disabled.secret());
        assertFalse(disabled.updatedAt().isBefore(endpoint.updatedAt()));
        WebhookEndpoint rotated = hooks.rotateSecret(ids.tenant, endpoint.id()).orElseThrow();
        String newSecret = rotated.secret().orElseThrow();
        assertTrue(newSecret.startsWith("whsec_"));
        assertNotEquals(secret, newSecret);
        assertTrue(rotated.previousSecretExpiresAt().isPresent(), "the old secret keeps signing for a while");

        assertTrue(hooks.delete(ids.tenant, endpoint.id()));
        assertFalse(hooks.delete(ids.tenant, endpoint.id()));
        assertEquals(Optional.empty(), hooks.get(ids.tenant, endpoint.id()));
        assertEquals(Optional.empty(), hooks.update(ids.tenant, endpoint.id(),
                WebhookEndpointUpdate.builder().enabled(true).build()));
        assertEquals(Optional.empty(), hooks.rotateSecret(ids.tenant, endpoint.id()));
    }

    @Test
    @DisplayName("C22 webhook endpoints are checked")
    void c22() {
        Ids ids = Ids.fresh();
        ApiException invalid = assertThrows(ApiException.class, () -> publisher().webhooks().create(ids.tenant,
                WebhookEndpointCreate.builder().url("ftp://example.com/hook").build()));
        assertEquals(List.of("422", "invalid_endpoint"), List.of(String.valueOf(invalid.status()), invalid.code()));
        Webhooks sender = NotifyKit.builder().baseUrl(JWT_URL).token(serviceToken(ids.tenant)).build().webhooks();
        assertEquals(List.of(), sender.list(ids.tenant));
        ApiException forbidden = assertThrows(ApiException.class, () -> sender.create(ids.tenant + "-other",
                WebhookEndpointCreate.builder().url(CONTROL + "/hooks/never").build()));
        assertEquals(List.of("403", "forbidden_tenant"), List.of(String.valueOf(forbidden.status()), forbidden.code()));
    }

    @Test
    @DisplayName("a listener that throws doesn't stop the stream")
    void throwingListener() throws Exception {
        Ids ids = Ids.fresh();
        List<Notification> seen = new CopyOnWriteArrayList<>();
        List<OpenInfo> opens = new CopyOnWriteArrayList<>();
        Subscription subscription = devClient(DEV_URL, ids).subscribe(new SubscriptionListener() {
            @Override
            public void onNotification(Notification notification) {
                seen.add(notification);
                throw new IllegalStateException("bug in the app (expected by this test)");
            }

            @Override
            public void onOpen(OpenInfo info) {
                opens.add(info);
            }
        });
        subscriptions.add(subscription);
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (opens.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        publisher().publish(durable(ids, n(1)));
        publisher().publish(durable(ids, n(2)));
        while (seen.size() < 2 && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertEquals(2, seen.size());
        assertEquals(1, opens.size(), "same connection");
        assertNotNull(subscription.cursor().orElse(null));
    }
}
