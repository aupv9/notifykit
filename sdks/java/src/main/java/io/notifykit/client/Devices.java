package io.notifykit.client;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The authenticated user's push devices (needs a user token): what a mobile app registers after
 * getting its FCM or APNs token. {@code platform} is {@code fcm} or {@code apns}; anything else
 * is {@link ApiException} 422 {@code invalid_device}. All calls are retried like any request
 * that is safe to repeat.
 */
public final class Devices {
    private final NotifyKit client;

    Devices(NotifyKit client) {
        this.client = client;
    }

    /** Registers a device for this user, moving it from whoever had it. Registering again is harmless. */
    public void register(String platform, String token) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("platform", Objects.requireNonNull(platform, "platform"));
        body.put("token", Objects.requireNonNull(token, "token"));
        client.call("PUT", "/v1/devices", Map.of(), Json.write(body), true, answer -> null);
    }

    /** {@code false} if this user has no such device. */
    public boolean unregister(String platform, String token) {
        String path = "/v1/devices/" + NotifyKit.encodeSegment(Objects.requireNonNull(platform, "platform")) + "/"
                + NotifyKit.encodeSegment(Objects.requireNonNull(token, "token"));
        try {
            client.call("DELETE", path, Map.of(), null, true, answer -> null);
            return true;
        } catch (ApiException err) {
            if (err.status() == 404) {
                return false;
            }
            throw err;
        }
    }

    /** Oldest registration first. */
    public List<Device> list() {
        return client.call("GET", "/v1/devices", Map.of(), null, true, body -> {
            if (Json.parse(body) instanceof Map<?, ?> map && map.get("devices") instanceof List<?> raw) {
                List<Device> devices = new ArrayList<>(raw.size());
                for (Object item : raw) {
                    if (item instanceof Map<?, ?> device && device.get("platform") instanceof String platform
                            && device.get("token") instanceof String token
                            && device.get("registered_at") instanceof String registeredAt) {
                        Instant at = Wire.instant(registeredAt, "device", body);
                        devices.add(new Device(platform, token, at));
                    } else {
                        throw Wire.unexpected("device", body);
                    }
                }
                return devices;
            }
            throw Wire.unexpected("device list", body);
        });
    }
}
