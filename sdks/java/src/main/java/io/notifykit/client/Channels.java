package io.notifykit.client;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * External delivery besides streams and the inbox, for durable notifications: a push to the
 * recipients' devices, an email. Either may be {@code null}. Webhooks aren't requested here: they
 * are subscriptions configured on the server.
 *
 * <pre>{@code
 * Channels.ofPush(new PushMessage("Order completed", "SO123 is on its way"))
 *     .withEmail(EmailMessage.builder().to("alice@example.com").subject("Order completed")
 *         .text("It's on its way.").build());
 * }</pre>
 */
public record Channels(PushMessage push, EmailMessage email) {
    public static Channels ofPush(PushMessage push) {
        return new Channels(push, null);
    }

    public static Channels ofEmail(EmailMessage email) {
        return new Channels(null, email);
    }

    public Channels withPush(PushMessage push) {
        return new Channels(push, email);
    }

    public Channels withEmail(EmailMessage email) {
        return new Channels(push, email);
    }

    Map<String, Object> toJson() {
        Map<String, Object> json = new LinkedHashMap<>();
        if (push != null) {
            json.put("push", push.toJson());
        }
        if (email != null) {
            json.put("email", email.toJson());
        }
        return json;
    }
}
