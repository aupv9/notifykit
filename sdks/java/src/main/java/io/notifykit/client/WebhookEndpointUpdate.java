package io.notifykit.client;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Changes to a webhook endpoint for {@link Webhooks#update}: the fields set change (checked like a
 * new endpoint), the {@code null} ones stay as they are.
 *
 * <pre>{@code
 * WebhookEndpointUpdate.builder().enabled(false).build();
 * }</pre>
 */
public record WebhookEndpointUpdate(String url, String description, List<String> eventTypes, Boolean enabled) {
    public WebhookEndpointUpdate {
        eventTypes = eventTypes == null ? null : List.copyOf(eventTypes);
    }

    public static Builder builder() {
        return new Builder();
    }

    String toJson() {
        Map<String, Object> json = new LinkedHashMap<>();
        if (url != null) {
            json.put("url", url);
        }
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

        public WebhookEndpointUpdate build() {
            return new WebhookEndpointUpdate(url, description, eventTypes, enabled);
        }
    }
}
