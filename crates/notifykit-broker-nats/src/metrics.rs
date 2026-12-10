//! NATS broker metrics (see `notifykit_core::metrics` for conventions).

use metrics::{describe_counter, describe_gauge};

pub const NATS_CONNECTED: &str = "notifykit_nats_connected";
pub const NATS_RECONNECTS_TOTAL: &str = "notifykit_nats_reconnects_total";
pub const NATS_SUBSCRIPTIONS: &str = "notifykit_nats_subscriptions";
pub const NATS_DROPPED_TOTAL: &str = "notifykit_nats_dropped_total";
pub const NATS_SLOW_CONSUMER_TOTAL: &str = "notifykit_nats_slow_consumer_total";
pub const NATS_UNDECODABLE_TOTAL: &str = "notifykit_nats_undecodable_total";

pub fn describe() {
    describe_gauge!(
        NATS_CONNECTED,
        "1 while connected to a NATS server, 0 while reconnecting."
    );
    describe_counter!(
        NATS_RECONNECTS_TOTAL,
        "Times the NATS connection was lost and re-established; each is reported as a gap."
    );
    describe_gauge!(
        NATS_SUBSCRIPTIONS,
        "Tenant subjects this node subscribes to (targeted routing)."
    );
    describe_counter!(
        NATS_DROPPED_TOTAL,
        "Events dropped because the dispatcher fell behind the NATS subscription."
    );
    describe_counter!(
        NATS_SLOW_CONSUMER_TOTAL,
        "Times async-nats dropped messages of a subscription that was read too slowly."
    );
    describe_counter!(
        NATS_UNDECODABLE_TOTAL,
        "Messages on NotifyKit subjects that could not be decoded (other versions or publishers)."
    );
}
