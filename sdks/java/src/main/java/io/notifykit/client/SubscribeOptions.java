package io.notifykit.client;

import java.time.Duration;
import java.util.Objects;

/** How {@link NotifyKit#subscribe(SubscribeOptions, SubscriptionListener)} streams. */
public final class SubscribeOptions {
    private final String cursor;
    private final Duration idleTimeout;
    private final Duration initialDelay;
    private final Duration maxDelay;

    private SubscribeOptions(Builder builder) {
        this.cursor = builder.cursor;
        this.idleTimeout = builder.idleTimeout;
        this.initialDelay = builder.initialDelay;
        this.maxDelay = builder.maxDelay;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Start now, with the default timings. */
    public static SubscribeOptions defaults() {
        return builder().build();
    }

    String cursor() {
        return cursor;
    }

    Duration idleTimeout() {
        return idleTimeout;
    }

    Duration initialDelay() {
        return initialDelay;
    }

    Duration maxDelay() {
        return maxDelay;
    }

    public static final class Builder {
        private String cursor;
        private Duration idleTimeout = Duration.ofSeconds(45);
        private Duration initialDelay = Duration.ofSeconds(1);
        private Duration maxDelay = Duration.ofSeconds(30);

        private Builder() {}

        /**
         * Resume after this cursor (a previous subscription's {@link Subscription#cursor()}):
         * durable notifications published since are delivered first. Without it, the stream
         * starts now.
         */
        public Builder cursor(String cursor) {
            this.cursor = cursor == null || cursor.isEmpty() ? null : cursor;
            return this;
        }

        /**
         * Reconnect when nothing arrives, not even a heartbeat, for this long. Default 45 s:
         * three of the server's heartbeats.
         */
        public Builder idleTimeout(Duration idleTimeout) {
            this.idleTimeout = positive(idleTimeout, "idleTimeout");
            return this;
        }

        /** First reconnect delay when the server didn't suggest one. Default 1 s. */
        public Builder initialDelay(Duration initialDelay) {
            this.initialDelay = positive(initialDelay, "initialDelay");
            return this;
        }

        /** Longest reconnect delay. Default 30 s. */
        public Builder maxDelay(Duration maxDelay) {
            this.maxDelay = positive(maxDelay, "maxDelay");
            return this;
        }

        public SubscribeOptions build() {
            return new SubscribeOptions(this);
        }

        private static Duration positive(Duration duration, String name) {
            Objects.requireNonNull(duration, name);
            if (duration.isNegative() || duration.isZero()) {
                throw new IllegalArgumentException(name + " must be positive");
            }
            return duration;
        }
    }
}
