//! Wall-clock helpers. Latency is measured from the publisher's clock (in
//! the payload) to the reader's: both run in this process.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

pub fn now_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| u64::try_from(since.as_micros()).unwrap_or(u64::MAX))
        .unwrap_or_default()
}

/// Milliseconds since `epoch_us`, or 0 while it is unset.
pub fn since_ms(epoch_us: &AtomicU64) -> u64 {
    match epoch_us.load(Ordering::Relaxed) {
        0 => 0,
        epoch => now_us().saturating_sub(epoch) / 1000,
    }
}
