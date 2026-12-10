package io.notifykit.client;

import java.time.Instant;

/**
 * A registered push device.
 *
 * @param platform {@code fcm} or {@code apns}
 * @param token the provider's device token
 * @param registeredAt when it was (last) registered
 */
public record Device(String platform, String token, Instant registeredAt) {}
