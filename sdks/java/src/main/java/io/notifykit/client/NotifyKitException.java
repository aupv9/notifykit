package io.notifykit.client;

/** Base class of every exception the client throws or reports. Unchecked. */
public class NotifyKitException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public NotifyKitException(String message) {
        super(message);
    }

    public NotifyKitException(String message, Throwable cause) {
        super(message, cause);
    }
}
