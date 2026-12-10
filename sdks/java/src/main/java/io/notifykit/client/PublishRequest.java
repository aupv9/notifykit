package io.notifykit.client;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * A notification to publish.
 *
 * <pre>{@code
 * PublishRequest.builder()
 *     .tenantId("acme")
 *     .target(Target.user("alice"))
 *     .eventType("ORDER_COMPLETED")
 *     .durable()
 *     .payload(Map.of("orderId", "SO123"))
 *     .build();
 * }</pre>
 */
public final class PublishRequest {
    private final String tenantId;
    private final Target target;
    private final String eventType;
    private final DeliveryMode deliveryMode;
    private final String idempotencyKey;
    private final String payloadJson;
    private final Channels channels;

    private PublishRequest(Builder builder) {
        this.tenantId = Objects.requireNonNull(builder.tenantId, "tenantId");
        this.target = Objects.requireNonNull(builder.target, "target");
        this.eventType = Objects.requireNonNull(builder.eventType, "eventType");
        this.deliveryMode = builder.deliveryMode;
        this.idempotencyKey = builder.idempotencyKey;
        this.payloadJson = builder.payloadJson;
        this.channels = builder.channels;
    }

    public static Builder builder() {
        return new Builder();
    }

    public String tenantId() {
        return tenantId;
    }

    public Target target() {
        return target;
    }

    public String eventType() {
        return eventType;
    }

    public DeliveryMode deliveryMode() {
        return deliveryMode;
    }

    public Optional<String> idempotencyKey() {
        return Optional.ofNullable(idempotencyKey);
    }

    /** The payload as the JSON text that will be sent. */
    public String payloadJson() {
        return payloadJson;
    }

    /** External delivery asked for, if any. */
    public Optional<Channels> channels() {
        return Optional.ofNullable(channels);
    }

    /** The request body, with {@code key} as the idempotency key (or none). */
    String toJson(String key) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("tenant_id", tenantId);
        body.put("target", target.toJson());
        body.put("event_type", eventType);
        body.put("delivery_mode", deliveryMode.wire());
        if (key != null) {
            body.put("idempotency_key", key);
        }
        body.put("payload", new Json.Raw(payloadJson));
        if (channels != null) {
            body.put("channels", channels.toJson());
        }
        return Json.write(body);
    }

    public static final class Builder {
        private String tenantId;
        private Target target;
        private String eventType;
        private DeliveryMode deliveryMode = DeliveryMode.EPHEMERAL;
        private String idempotencyKey;
        private String payloadJson = "null";
        private Channels channels;

        private Builder() {}

        public Builder tenantId(String tenantId) {
            this.tenantId = tenantId;
            return this;
        }

        public Builder target(Target target) {
            this.target = target;
            return this;
        }

        /** {@code ORDER_COMPLETED}: also the SSE event name. */
        public Builder eventType(String eventType) {
            this.eventType = eventType;
            return this;
        }

        /** Default {@link DeliveryMode#EPHEMERAL}. */
        public Builder deliveryMode(DeliveryMode deliveryMode) {
            this.deliveryMode = Objects.requireNonNull(deliveryMode, "deliveryMode");
            return this;
        }

        /** Same as {@code deliveryMode(DeliveryMode.DURABLE)}. */
        public Builder durable() {
            return deliveryMode(DeliveryMode.DURABLE);
        }

        /**
         * Deduplicates durable notifications within the tenant: a repeat returns the first
         * receipt with {@code duplicate} set and is not delivered again. Durable notifications
         * without one get a random key, so the client can retry them safely.
         */
        public Builder idempotencyKey(String idempotencyKey) {
            this.idempotencyKey = idempotencyKey;
            return this;
        }

        /**
         * The payload as plain values: {@code Map}, {@code List}/{@code Iterable}, arrays,
         * {@code String}, {@code Number}, {@code Boolean} or {@code null}, nested freely.
         *
         * @throws NotifyKitException for anything else; serialize it yourself and use
         *     {@link #payloadJson(String)}
         */
        public Builder payload(Object payload) {
            this.payloadJson = Json.write(payload);
            return this;
        }

        /** The payload as JSON text, e.g. from your own JSON library. Checked to be valid JSON. */
        public Builder payloadJson(String json) {
            Json.parse(Objects.requireNonNull(json, "json"));
            this.payloadJson = json;
            return this;
        }

        /**
         * External delivery: a push to the recipients' devices, an email. Durable notifications
         * only; a channel the server doesn't have is {@link ApiException} 422 {@code
         * channel_unavailable}.
         */
        public Builder channels(Channels channels) {
            this.channels = channels;
            return this;
        }

        public PublishRequest build() {
            return new PublishRequest(this);
        }
    }
}
