package io.notifykit.client;

import java.util.Map;
import java.util.Set;

/**
 * The server answered with an error status. {@link #code()} is the machine-readable
 * {@code error} field of the body ({@code invalid_notification}, {@code forbidden_tenant},
 * {@code unauthorized}, …), or {@code http_<status>} when the body isn't NotifyKit's (a
 * proxy's error page, for instance).
 */
public class ApiException extends NotifyKitException {
    private static final long serialVersionUID = 1L;

    /** Statuses worth trying again: the server or something in front of it is busy or restarting. */
    private static final Set<Integer> RETRYABLE = Set.of(408, 429, 500, 502, 503, 504);

    private final int status;
    private final String code;
    private final String detail;

    public ApiException(int status, String code, String detail) {
        super(status + " " + code + ": " + detail);
        this.status = status;
        this.code = code;
        this.detail = detail;
    }

    /** The HTTP status. */
    public int status() {
        return status;
    }

    /** The {@code error} field of the body, or {@code http_<status>}. */
    public String code() {
        return code;
    }

    /** The server's explanation (the {@code message} field of the body). */
    public String detail() {
        return detail;
    }

    /** 408, 429 and 5xx: the same request may succeed later. */
    public boolean isRetryable() {
        return RETRYABLE.contains(status);
    }

    /** Reads {@code {"error", "message"}} from an error response body. */
    static ApiException from(int status, String body) {
        String text = body == null ? "" : body;
        try {
            if (Json.parse(text) instanceof Map<?, ?> map && map.get("error") instanceof String error) {
                String message = map.get("message") instanceof String m ? m : error;
                return new ApiException(status, error, message);
            }
        } catch (NotifyKitException notJson) {
            // A proxy or load balancer answered.
        }
        String message = text.strip();
        if (message.length() > 200) {
            message = message.substring(0, 200);
        }
        return new ApiException(status, "http_" + status, message.isEmpty() ? "request failed" : message);
    }
}
