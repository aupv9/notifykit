package io.notifykit.client;

import java.io.ByteArrayOutputStream;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A live stream of the authenticated user's notifications over Server-Sent Events, read on a
 * daemon thread of its own.
 *
 * <p>Reconnects on its own (honouring the server's {@code retry}, then backing off
 * exponentially) and resumes after the last cursor, so durable notifications are neither lost
 * nor repeated; ephemeral ones sent while disconnected are lost. When the token expires, it asks
 * the token provider for a fresh one and reconnects at once. A connection silent for the idle
 * timeout (no heartbeat either) is replaced.
 */
public final class Subscription implements AutoCloseable {
    private static final String REAUTHENTICATE = "notifykit.reauthenticate";
    private static final int MAX_ERROR_BODY = 64 * 1024;
    private static final AtomicInteger THREADS = new AtomicInteger();

    private final NotifyKit client;
    private final SubscriptionListener listener;
    private final long idleTimeoutMs;
    private final long initialDelayMs;
    private final long maxDelayMs;
    private final Thread thread;

    /** Held while a callback runs, so {@link #close()} waits for one in flight. */
    private final Object callbacks = new Object();
    private final AtomicBoolean closeReported = new AtomicBoolean();
    private final CountDownLatch stopped = new CountDownLatch(1);
    private volatile boolean closed;
    private volatile String cursor;
    private volatile Long retryHint;
    private volatile CompletableFuture<?> connecting;
    private volatile StreamBody body;

    // Subscription thread only.
    /** Consecutive attempts that never opened: drives the backoff. */
    private int failures;
    /** Reconnects since the last open, for {@link ReconnectInfo#attempt()}. */
    private int attempts;

    private Subscription(NotifyKit client, SubscribeOptions options, SubscriptionListener listener) {
        this.client = client;
        this.listener = listener;
        this.cursor = options.cursor();
        this.idleTimeoutMs = options.idleTimeout().toMillis();
        this.initialDelayMs = options.initialDelay().toMillis();
        this.maxDelayMs = options.maxDelay().toMillis();
        this.thread = new Thread(this::run, "notifykit-subscription-" + THREADS.incrementAndGet());
        this.thread.setDaemon(true);
    }

    static Subscription start(NotifyKit client, SubscribeOptions options, SubscriptionListener listener) {
        Subscription subscription = new Subscription(client, options, listener);
        subscription.thread.start();
        return subscription;
    }

    /**
     * The last position received: the cursor of the last durable notification delivered, or the
     * stream's starting position. Save it to resume later with {@link
     * SubscribeOptions.Builder#cursor(String)}.
     */
    public Optional<String> cursor() {
        return Optional.ofNullable(cursor);
    }

    public boolean isClosed() {
        return closed;
    }

    /**
     * Stops for good: idempotent, from any thread, including a listener callback. Waits for a
     * callback running on another thread to return; none starts after. {@link
     * SubscriptionListener#onClose} is called without an error, unless the subscription had
     * already stopped.
     */
    @Override
    public void close() {
        finish(null);
    }

    private void finish(NotifyKitException error) {
        closed = true;
        stopped.countDown();
        CompletableFuture<?> pending = connecting;
        if (pending != null) {
            pending.cancel(true);
        }
        StreamBody stream = body;
        if (stream != null) {
            stream.cancel();
        }
        if (closeReported.compareAndSet(false, true)) {
            synchronized (callbacks) {
                safely(() -> listener.onClose(error));
            }
        }
    }

    private enum Kind { RETRY, REAUTHENTICATE, UNAUTHORIZED, CURSOR_REJECTED, FATAL, CLOSED }

    /** How one connection ended. {@code opened}: it had worked, so the backoff starts over. */
    private record Outcome(Kind kind, NotifyKitException error, boolean opened) {
        static final Outcome CLOSED = new Outcome(Kind.CLOSED, null, false);
        static final Outcome REAUTHENTICATE = new Outcome(Kind.REAUTHENTICATE, null, true);

        static Outcome retry(NotifyKitException error, boolean opened) {
            return new Outcome(Kind.RETRY, error, opened);
        }
    }

    private void run() {
        boolean forceRefresh = false;
        boolean rejectedOnce = false;
        try {
            while (!closed) {
                Outcome outcome = connect(forceRefresh);
                if (closed || outcome.kind() == Kind.CLOSED) {
                    return;
                }
                forceRefresh = false;
                long delayMs = 0;
                NotifyKitException error;
                switch (outcome.kind()) {
                    case FATAL -> {
                        finish(outcome.error());
                        return;
                    }
                    case UNAUTHORIZED -> {
                        // Once with a fresh token; twice in a row means it won't work.
                        if (rejectedOnce || !client.refreshableToken()) {
                            finish(outcome.error());
                            return;
                        }
                        forceRefresh = true;
                        error = outcome.error();
                    }
                    case REAUTHENTICATE -> {
                        forceRefresh = true;
                        error = new NotifyKitException("credentials expired; reconnecting with a fresh token");
                    }
                    case CURSOR_REJECTED -> {
                        cursor = null;
                        error = outcome.error();
                    }
                    case RETRY -> {
                        if (outcome.opened()) {
                            failures = 0;
                        }
                        delayMs = backoff(failures++);
                        error = outcome.error();
                    }
                    default -> throw new IllegalStateException(outcome.kind().name());
                }
                rejectedOnce = outcome.kind() == Kind.UNAUTHORIZED;
                attempts++;
                ReconnectInfo info = new ReconnectInfo(attempts, Duration.ofMillis(delayMs), error);
                callback(() -> listener.onReconnecting(info));
                if (delayMs > 0 && stopped.await(delayMs, TimeUnit.MILLISECONDS)) {
                    return;
                }
            }
        } catch (InterruptedException err) {
            finish(new NotifyKitException("subscription thread interrupted", err));
        } catch (RuntimeException | Error err) {
            finish(new NotifyKitException("subscription failed: " + NotifyKit.describe(err), err));
        }
    }

    /** The state of one connection while it is read. */
    private static final class Attempt {
        final String resumedFrom;
        boolean opened;
        boolean reauthenticate;
        NotifyKitException failure;

        Attempt(String resumedFrom) {
            this.resumedFrom = resumedFrom;
        }
    }

    /** One connection, from opening to its end. */
    private Outcome connect(boolean forceRefresh) throws InterruptedException {
        Attempt attempt = new Attempt(cursor);
        Map<String, String> headers;
        try {
            headers = client.headers(forceRefresh, Map.of("accept", "text/event-stream", "cache-control", "no-cache"));
        } catch (RuntimeException err) {
            return Outcome.retry(
                    new NotifyKitException("token provider failed: " + NotifyKit.describe(err), err), false);
        }
        HttpRequest.Builder request = HttpRequest.newBuilder(client.uri("/v1/stream", Map.of())).GET();
        headers.forEach(request::header);
        if (attempt.resumedFrom != null) {
            request.header("last-event-id", attempt.resumedFrom);
        }

        StreamBody stream = new StreamBody();
        body = stream;
        CompletableFuture<HttpResponse<StreamBody>> future =
                client.http().sendAsync(request.build(), info -> stream);
        connecting = future;
        try {
            if (closed) {
                return Outcome.CLOSED;
            }
            HttpResponse<StreamBody> response;
            try {
                response = future.get(idleTimeoutMs, TimeUnit.MILLISECONDS);
            } catch (TimeoutException err) {
                return Outcome.retry(idle(err), false);
            } catch (CancellationException err) {
                return closed ? Outcome.CLOSED : Outcome.retry(new ConnectionException("stream cancelled", err), false);
            } catch (ExecutionException err) {
                return closed ? Outcome.CLOSED : Outcome.retry(failed(err.getCause()), false);
            } finally {
                connecting = null;
            }

            int status = response.statusCode();
            if (status < 200 || status >= 300) {
                ApiException error = ApiException.from(status, stream.readAll(idleTimeoutMs, MAX_ERROR_BODY));
                if (status == 401) {
                    return new Outcome(Kind.UNAUTHORIZED, error, false);
                }
                if (status == 400 && "invalid_last_event_id".equals(error.code())) {
                    return new Outcome(Kind.CURSOR_REJECTED, error, false);
                }
                return error.isRetryable() ? Outcome.retry(error, false) : new Outcome(Kind.FATAL, error, false);
            }
            String type = response.headers().firstValue("content-type").orElse("");
            if (!type.contains("text/event-stream")) {
                return Outcome.retry(new ConnectionException(
                        "expected an event stream, got " + (type.isEmpty() ? "no body" : type)), false);
            }

            SseParser parser = new SseParser(frame -> onFrame(frame, attempt));
            while (true) {
                Object item = stream.poll(idleTimeoutMs);
                if (closed) {
                    return Outcome.CLOSED;
                }
                if (item == null) {
                    return Outcome.retry(idle(null), attempt.opened);
                }
                if (item == StreamBody.END) {
                    return Outcome.retry(new ConnectionException("the server ended the stream"), attempt.opened);
                }
                if (item == StreamBody.CANCELLED) {
                    return Outcome.CLOSED;
                }
                if (item instanceof Throwable err) {
                    return Outcome.retry(failed(err), attempt.opened);
                }
                @SuppressWarnings("unchecked")
                List<ByteBuffer> buffers = (List<ByteBuffer>) item;
                for (ByteBuffer buffer : buffers) {
                    parser.push(buffer);
                }
                if (closed) {
                    return Outcome.CLOSED;
                }
                if (attempt.reauthenticate) {
                    return Outcome.REAUTHENTICATE;
                }
                if (attempt.failure != null) {
                    return Outcome.retry(attempt.failure, attempt.opened);
                }
            }
        } finally {
            future.cancel(true);
            stream.cancel(); // releases the connection
            body = null;
        }
    }

    private void onFrame(SseParser.Frame frame, Attempt attempt) {
        if (closed || attempt.reauthenticate || attempt.failure != null) {
            return;
        }
        if (frame.retry() != null) {
            retryHint = frame.retry();
        }
        Notification notification = null;
        if (frame.data() != null && !REAUTHENTICATE.equals(frame.event())) {
            try {
                notification = Notification.fromJson(frame.data());
            } catch (NotifyKitException err) {
                attempt.failure = new NotifyKitException("undecodable notification: " + err.getMessage(), err);
                return;
            }
        }
        if (frame.id() != null && !frame.id().isEmpty()) {
            cursor = frame.id();
        }
        if (!attempt.opened) {
            attempt.opened = true;
            failures = 0;
            attempts = 0;
            String position = cursor;
            OpenInfo info = new OpenInfo(position == null ? "" : position, attempt.resumedFrom);
            callback(() -> listener.onOpen(info));
        }
        if (REAUTHENTICATE.equals(frame.event()) && frame.data() != null) {
            attempt.reauthenticate = true;
        } else if (notification != null) {
            Notification delivered = notification;
            callback(() -> listener.onNotification(delivered));
        }
    }

    private ConnectionException idle(Throwable cause) {
        return new ConnectionException("no data for " + idleTimeoutMs + " ms", cause);
    }

    private static ConnectionException failed(Throwable cause) {
        return new ConnectionException("stream failed: " + NotifyKit.describe(cause), cause);
    }

    /** Equal jitter around an exponential ceiling, from the server's {@code retry} hint. */
    private long backoff(int failures) {
        Long hint = retryHint;
        double base = hint != null ? hint : initialDelayMs;
        double ceiling = Math.min(maxDelayMs, base * Math.pow(2, Math.min(failures, 20)));
        return Math.round(ceiling / 2 + ThreadLocalRandom.current().nextDouble() * ceiling / 2);
    }

    /** Runs a listener callback unless closed; one at a time. */
    private void callback(Runnable callback) {
        synchronized (callbacks) {
            if (!closed) {
                safely(callback);
            }
        }
    }

    /** A throwing callback must not break the stream: report it like an uncaught exception. */
    private static void safely(Runnable callback) {
        try {
            callback.run();
        } catch (VirtualMachineError fatal) {
            throw fatal;
        } catch (Throwable err) {
            Thread current = Thread.currentThread();
            current.getUncaughtExceptionHandler().uncaughtException(current, err);
        }
    }

    /**
     * The response body as a queue the subscription thread reads with a timeout (a blocking read
     * of an {@code InputStream} body can't time out), one buffer list at a time.
     */
    static final class StreamBody implements HttpResponse.BodySubscriber<StreamBody> {
        static final Object END = new Object();
        static final Object CANCELLED = new Object();

        private final LinkedBlockingQueue<Object> queue = new LinkedBlockingQueue<>();
        private final CompletableFuture<Flow.Subscription> subscription = new CompletableFuture<>();
        private final AtomicBoolean cancelled = new AtomicBoolean();

        @Override
        public CompletionStage<StreamBody> getBody() {
            return CompletableFuture.completedFuture(this);
        }

        @Override
        public void onSubscribe(Flow.Subscription s) {
            subscription.complete(s);
            if (cancelled.get()) {
                s.cancel();
            } else {
                s.request(1);
            }
        }

        @Override
        public void onNext(List<ByteBuffer> item) {
            queue.add(item);
        }

        @Override
        public void onError(Throwable error) {
            queue.add(error);
        }

        @Override
        public void onComplete() {
            queue.add(END);
        }

        /** The next buffers, {@link #END}, a {@code Throwable}, {@link #CANCELLED}, or {@code null} on timeout. */
        Object poll(long timeoutMs) throws InterruptedException {
            Object item = queue.poll(timeoutMs, TimeUnit.MILLISECONDS);
            if (item instanceof List<?>) {
                subscription.thenAccept(s -> s.request(1));
            }
            return item;
        }

        /** A whole (error) body, at most {@code limit} bytes, within {@code timeoutMs}. */
        String readAll(long timeoutMs, int limit) throws InterruptedException {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            while (out.size() < limit) {
                long left = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
                Object item = left > 0 ? poll(left) : null;
                if (!(item instanceof List<?> buffers)) {
                    break;
                }
                for (Object buffer : buffers) {
                    ByteBuffer bytes = (ByteBuffer) buffer;
                    byte[] chunk = new byte[bytes.remaining()];
                    bytes.get(chunk);
                    out.write(chunk, 0, chunk.length);
                }
            }
            return out.toString(java.nio.charset.StandardCharsets.UTF_8);
        }

        void cancel() {
            if (cancelled.compareAndSet(false, true)) {
                subscription.thenAccept(Flow.Subscription::cancel);
                queue.add(CANCELLED);
            }
        }
    }
}
