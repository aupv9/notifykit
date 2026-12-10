package io.notifykit.client;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** What became of a durable notification's external deliveries. */
public final class DeliveryReport {
    private final boolean dispatching;
    private final List<DeliveryStatus> deliveries;

    DeliveryReport(boolean dispatching, List<DeliveryStatus> deliveries) {
        this.dispatching = dispatching;
        this.deliveries = List.copyOf(deliveries);
    }

    /** Still waiting to be dispatched: its deliveries aren't known yet. */
    public boolean dispatching() {
        return dispatching;
    }

    public List<DeliveryStatus> deliveries() {
        return deliveries;
    }

    static DeliveryReport fromJson(String body) {
        if (Json.parse(body) instanceof Map<?, ?> map && map.get("dispatching") instanceof Boolean dispatching
                && map.get("deliveries") instanceof List<?> raw) {
            List<DeliveryStatus> deliveries = new ArrayList<>(raw.size());
            for (Object item : raw) {
                if (!(item instanceof Map<?, ?> delivery)) {
                    throw Wire.unexpected("delivery", body);
                }
                deliveries.add(DeliveryStatus.fromMap(delivery, body));
            }
            return new DeliveryReport(dispatching, deliveries);
        }
        throw Wire.unexpected("delivery report", body);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof DeliveryReport that && dispatching == that.dispatching
                && deliveries.equals(that.deliveries);
    }

    @Override
    public int hashCode() {
        return Objects.hash(dispatching, deliveries);
    }

    @Override
    public String toString() {
        return "DeliveryReport{dispatching=" + dispatching + ", deliveries=" + deliveries + "}";
    }
}
