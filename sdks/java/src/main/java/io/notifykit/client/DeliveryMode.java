package io.notifykit.client;

/** How a notification is delivered. */
public enum DeliveryMode {
    /** Delivered to whoever is connected, never stored. The default. */
    EPHEMERAL("ephemeral"),
    /**
     * Stored before {@code publish} returns, replayed to clients that reconnect, and kept in
     * each recipient's inbox.
     */
    DURABLE("durable");

    private final String wire;

    DeliveryMode(String wire) {
        this.wire = wire;
    }

    String wire() {
        return wire;
    }
}
