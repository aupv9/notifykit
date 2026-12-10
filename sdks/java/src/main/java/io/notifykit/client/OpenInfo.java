package io.notifykit.client;

import java.util.Optional;

/** A stream connection opened. */
public final class OpenInfo {
    private final String position;
    private final String resumedFrom;

    OpenInfo(String position, String resumedFrom) {
        this.position = position;
        this.resumedFrom = resumedFrom;
    }

    /** The stream's position: everything after it will be delivered. */
    public String position() {
        return position;
    }

    /**
     * The cursor this connection resumed after. Empty on a fresh start, and after the server
     * rejected the cursor: notifications may have been missed then, so reload the inbox.
     */
    public Optional<String> resumedFrom() {
        return Optional.ofNullable(resumedFrom);
    }

    @Override
    public String toString() {
        return "OpenInfo{position=" + position + ", resumedFrom=" + resumedFrom + "}";
    }
}
