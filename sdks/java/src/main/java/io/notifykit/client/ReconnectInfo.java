package io.notifykit.client;

import java.time.Duration;

/**
 * A stream connection ended or failed and the next attempt starts after {@code delay}.
 *
 * @param attempt consecutive attempts since the last connection opened (1, 2, …)
 * @param delay how long until the next attempt
 * @param error why the previous connection ended or failed
 */
public record ReconnectInfo(int attempt, Duration delay, NotifyKitException error) {}
