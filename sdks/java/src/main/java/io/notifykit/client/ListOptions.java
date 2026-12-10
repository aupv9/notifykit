package io.notifykit.client;

/** Which inbox page {@link Inbox#list(ListOptions)} returns. */
public final class ListOptions {
    private final String before;
    private final Integer limit;
    private final boolean unread;

    private ListOptions(Builder builder) {
        this.before = builder.before;
        this.limit = builder.limit;
        this.unread = builder.unread;
    }

    public static Builder builder() {
        return new Builder();
    }

    String before() {
        return before;
    }

    Integer limit() {
        return limit;
    }

    boolean unread() {
        return unread;
    }

    public static final class Builder {
        private String before;
        private Integer limit;
        private boolean unread;

        private Builder() {}

        /** A cursor: only items older than it (a previous page's {@code nextBefore}). */
        public Builder before(String before) {
            this.before = before;
            return this;
        }

        /** 1–100, default 20. */
        public Builder limit(int limit) {
            this.limit = limit;
            return this;
        }

        /** Only unread items. */
        public Builder unread(boolean unread) {
            this.unread = unread;
            return this;
        }

        public ListOptions build() {
            return new ListOptions(this);
        }
    }
}
