package io.notifykit.client;

import java.util.Map;

/** A notification in the user's inbox, with its read state. */
public final class InboxItem extends Notification {
    private final boolean read;

    InboxItem(Notification notification, boolean read) {
        super(notification);
        this.read = read;
    }

    /** Read state is per user, shared by all of their devices. */
    public boolean read() {
        return read;
    }

    static InboxItem fromMap(Map<String, Object> map, String rawPayload, String context) {
        if (!(map.get("read") instanceof Boolean read)) {
            throw Wire.unexpected("inbox item", context);
        }
        return new InboxItem(Notification.fromMap(map, rawPayload, context), read);
    }

    @Override
    public boolean equals(Object other) {
        return super.equals(other) && ((InboxItem) other).read == read;
    }

    @Override
    public int hashCode() {
        return 31 * super.hashCode() + Boolean.hashCode(read);
    }

    @Override
    public String toString() {
        return super.toString().replaceFirst("}$", ", read=" + read + "}");
    }
}
