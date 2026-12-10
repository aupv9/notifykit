//! Kafka broker metrics (see `notifykit_core::metrics` for conventions).

use metrics::{describe_counter, describe_gauge};

pub const KAFKA_PARTITIONS: &str = "notifykit_kafka_partitions";
pub const KAFKA_CONSUMER_LAG: &str = "notifykit_kafka_consumer_lag";
pub const KAFKA_FETCH_ERRORS_TOTAL: &str = "notifykit_kafka_fetch_errors_total";
pub const KAFKA_OFFSET_RESETS_TOTAL: &str = "notifykit_kafka_offset_resets_total";
pub const KAFKA_UNDECODABLE_TOTAL: &str = "notifykit_kafka_undecodable_total";

pub fn describe() {
    describe_gauge!(KAFKA_PARTITIONS, "Partitions of the NotifyKit topic.");
    describe_gauge!(
        KAFKA_CONSUMER_LAG,
        "Records this node has yet to read, per partition. Growing: the dispatcher or the \
         node can't keep up; events are late, not lost."
    );
    describe_counter!(
        KAFKA_FETCH_ERRORS_TOTAL,
        "Failed fetches, retried from the same offset (nothing is lost)."
    );
    describe_counter!(
        KAFKA_OFFSET_RESETS_TOTAL,
        "Times a consumer's offset was no longer valid (fell behind retention, or the topic \
         was truncated); reported as a gap, so connections re-read the store."
    );
    describe_counter!(
        KAFKA_UNDECODABLE_TOTAL,
        "Records on the NotifyKit topic that could not be decoded (other versions or producers)."
    );
}
