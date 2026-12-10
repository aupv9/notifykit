package io.notifykit.client;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** A page of the inbox, newest first. */
public final class InboxPage {
    private final List<InboxItem> items;
    private final String nextBefore;

    InboxPage(List<InboxItem> items, String nextBefore) {
        this.items = List.copyOf(items);
        this.nextBefore = nextBefore;
    }

    /** Newest first. */
    public List<InboxItem> items() {
        return items;
    }

    /** Pass as {@code before} for the next page; empty on the last one. */
    public Optional<String> nextBefore() {
        return Optional.ofNullable(nextBefore);
    }

    @SuppressWarnings("unchecked")
    static InboxPage fromJson(String body) {
        Json.Captured parsed = Json.parseCapturing(body, "payload");
        if (!(parsed.value() instanceof Map<?, ?> page) || !(page.get("items") instanceof List<?> raw)) {
            throw Wire.unexpected("inbox page", body);
        }
        List<InboxItem> items = new ArrayList<>(raw.size());
        for (Object item : raw) {
            if (!(item instanceof Map<?, ?> map)) {
                throw Wire.unexpected("inbox item", body);
            }
            Map<String, Object> object = (Map<String, Object>) map;
            items.add(InboxItem.fromMap(object, parsed.rawOf(object), body));
        }
        return new InboxPage(items, page.get("next_before") instanceof String next ? next : null);
    }

    @Override
    public String toString() {
        return "InboxPage{items=" + items + ", nextBefore=" + nextBefore + "}";
    }
}
