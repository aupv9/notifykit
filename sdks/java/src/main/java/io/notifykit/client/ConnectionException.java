package io.notifykit.client;

/** No answer: the connection failed, or the request timed out. */
public class ConnectionException extends NotifyKitException {
    private static final long serialVersionUID = 1L;

    public ConnectionException(String message) {
        super(message);
    }

    public ConnectionException(String message, Throwable cause) {
        super(message, cause);
    }
}
