package io.notifykit.client;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * An email to the listed addresses, one message each. At least one of {@code text} and {@code
 * html} is required (the server checks); {@code text}, {@code html} and {@code replyTo} may be
 * {@code null}.
 *
 * <pre>{@code
 * EmailMessage.builder()
 *     .to("alice@example.com")
 *     .subject("Order SO123 completed")
 *     .text("It's on its way.")
 *     .build();
 * }</pre>
 */
public record EmailMessage(List<String> to, String subject, String text, String html, String replyTo) {
    public EmailMessage {
        to = List.copyOf(Objects.requireNonNull(to, "to"));
        Objects.requireNonNull(subject, "subject");
    }

    public static Builder builder() {
        return new Builder();
    }

    Map<String, Object> toJson() {
        Map<String, Object> json = new LinkedHashMap<>();
        json.put("to", to);
        json.put("subject", subject);
        if (text != null) {
            json.put("text", text);
        }
        if (html != null) {
            json.put("html", html);
        }
        if (replyTo != null) {
            json.put("reply_to", replyTo);
        }
        return json;
    }

    public static final class Builder {
        private List<String> to = List.of();
        private String subject;
        private String text;
        private String html;
        private String replyTo;

        private Builder() {}

        public Builder to(String... addresses) {
            return to(Arrays.asList(addresses));
        }

        public Builder to(List<String> addresses) {
            this.to = addresses;
            return this;
        }

        public Builder subject(String subject) {
            this.subject = subject;
            return this;
        }

        /** The plain-text body. */
        public Builder text(String text) {
            this.text = text;
            return this;
        }

        public Builder html(String html) {
            this.html = html;
            return this;
        }

        public Builder replyTo(String replyTo) {
            this.replyTo = replyTo;
            return this;
        }

        public EmailMessage build() {
            return new EmailMessage(to, subject, text, html, replyTo);
        }
    }
}
