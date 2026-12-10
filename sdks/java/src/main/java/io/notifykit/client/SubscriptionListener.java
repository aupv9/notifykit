package io.notifykit.client;

/**
 * Receives what a {@link Subscription} reports, on the subscription's own thread, in order, one
 * call at a time. An exception thrown here goes to the thread's uncaught exception handler and
 * doesn't stop the stream.
 */
@FunctionalInterface
public interface SubscriptionListener {
    /** Called in order, once per notification. */
    void onNotification(Notification notification);

    /** A connection opened; everything after {@link OpenInfo#position()} will arrive. */
    default void onOpen(OpenInfo info) {}

    /** The connection ended or failed; the next attempt starts after {@link ReconnectInfo#delay()}. */
    default void onReconnecting(ReconnectInfo info) {}

    /**
     * The subscription stopped, exactly once: after {@link Subscription#close()} ({@code error}
     * is {@code null}, called on the closing thread), or on an error reconnecting can't fix
     * (401 after a fresh token, 403, 404, …).
     */
    default void onClose(NotifyKitException error) {}
}
