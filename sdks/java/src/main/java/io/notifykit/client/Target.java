package io.notifykit.client;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Who inside the tenant receives a notification. */
public sealed interface Target permits Target.User, Target.Users, Target.Broadcast {

    /** One user. */
    static Target user(String id) {
        return new User(id);
    }

    /** Up to 1,000 users. */
    static Target users(Iterable<String> ids) {
        List<String> list = new java.util.ArrayList<>();
        ids.forEach(list::add);
        return new Users(list);
    }

    /** Up to 1,000 users. */
    static Target users(String... ids) {
        return new Users(Arrays.asList(ids));
    }

    /** Every user of the tenant. */
    static Target broadcast() {
        return Broadcast.INSTANCE;
    }

    /** The wire form: {@code {"type": …, …}}. */
    Map<String, Object> toJson();

    record User(String id) implements Target {
        public User {
            Objects.requireNonNull(id, "id");
        }

        @Override
        public Map<String, Object> toJson() {
            Map<String, Object> json = new LinkedHashMap<>();
            json.put("type", "user");
            json.put("id", id);
            return json;
        }
    }

    record Users(List<String> ids) implements Target {
        public Users {
            ids = List.copyOf(ids);
        }

        @Override
        public Map<String, Object> toJson() {
            Map<String, Object> json = new LinkedHashMap<>();
            json.put("type", "users");
            json.put("ids", ids);
            return json;
        }
    }

    enum Broadcast implements Target {
        INSTANCE;

        @Override
        public Map<String, Object> toJson() {
            return Map.of("type", "broadcast");
        }
    }
}
