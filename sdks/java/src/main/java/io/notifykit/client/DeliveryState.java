package io.notifykit.client;

/** Where an external delivery stands. */
public enum DeliveryState {
    /** Waiting for its first or next attempt. */
    PENDING("pending"),
    DELIVERED("delivered"),
    /** Given up: a permanent error, or out of attempts. */
    FAILED("failed");

    private final String wire;

    DeliveryState(String wire) {
        this.wire = wire;
    }

    /** The name on the wire: {@code pending}, {@code delivered}, {@code failed}. */
    public String wire() {
        return wire;
    }

    static DeliveryState fromWire(String value) {
        for (DeliveryState state : values()) {
            if (state.wire.equals(value)) {
                return state;
            }
        }
        return null;
    }
}
