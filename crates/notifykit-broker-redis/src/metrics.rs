//! Redis broker metrics (see `notifykit_core::metrics` for conventions).

use metrics::{describe_counter, describe_gauge};

pub const REDIS_SUBSCRIBED: &str = "notifykit_redis_subscribed";
pub const REDIS_RECONNECTS_TOTAL: &str = "notifykit_redis_reconnects_total";
pub const REDIS_DROPPED_TOTAL: &str = "notifykit_redis_dropped_total";
pub const REDIS_UNDECODABLE_TOTAL: &str = "notifykit_redis_undecodable_total";

pub fn describe() {
    describe_gauge!(
        REDIS_SUBSCRIBED,
        "1 while the Redis subscription is up, 0 while it is being re-established."
    );
    describe_counter!(
        REDIS_RECONNECTS_TOTAL,
        "Times the Redis subscription was lost and re-established."
    );
    describe_counter!(
        REDIS_DROPPED_TOTAL,
        "Events dropped because the dispatcher fell behind the Redis subscription."
    );
    describe_counter!(
        REDIS_UNDECODABLE_TOTAL,
        "Messages on NotifyKit channels that could not be decoded (other versions or publishers)."
    );
}
