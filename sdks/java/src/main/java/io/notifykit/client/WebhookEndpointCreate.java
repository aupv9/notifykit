package io.notifykit.client;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * A new webhook endpoint for {@link Webhooks#create}. Only {@code url} is required; {@code
 * description} defaults to empty, {@code eventTypes} to all of them, {@code enabled} to {@code
 * true}.
 *
 * <pre>{@code
 * WebhookEndpointCreate.builder()
 *     .url("https://hooks.example.com/notifykit")
 *     .eventTypes("ORDER_*")
 *     .build();
 * }</pre>
 *
 * @param eventTypes event types to receive; {@code ORDER_*} matches a prefix
 */
public record WebhookEndpointCreate(String url, String description, List<String> eventTypes, Boolean enabled) {
    public WebhookEndpointCreate {
        Objects.requireNonNull(url, "url");
        eventTypes = eventTypes == null ? null : List.copyOf(eventTypes);
    }

    public static Builder builder() {
        return new Builder();
    }

    String toJson() {
        Map<String, Object> json = new LinkedHashMap<>();
        json.put("url", url);
        if (description != null) {
            json.put("description", description);
        }
        if (eventTypes != null) {
            json.put("event_types", eventTypes);
        }
        if (enabled != null) {
            json.put("enabled", enabled);
        }
        return Json.write(json);
    }

    public static final class Builder {
        private String url;
        private String description;
        private List<String> eventTypes;
        private Boolean enabled;

        private Builder() {}

        public Builder url(String url) {
            this.url = url;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder eventTypes(String... eventTypes) {
            return eventTypes(Arrays.asList(eventTypes));
        }

        public Builder eventTypes(List<String> eventTypes) {
            this.eventTypes = eventTypes;
            return this;
        }

        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        public WebhookEndpointCreate build() {
            return new WebhookEndpointCreate(url, description, eventTypes, enabled);
        }
    }
}
