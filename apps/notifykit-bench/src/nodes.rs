//! The nodes a client spreads over. A node that just failed is skipped, as
//! a load balancer's health checks would take it out, so the results show
//! the cluster's behavior rather than a client that keeps knocking on a
//! dead node: after a failure, one request at a time probes it every
//! [`HOLD_DOWN_US`], and the first success brings it back.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::clock::now_us;

/// How long a failed node is skipped before the next probe.
const HOLD_DOWN_US: u64 = 2_000_000;

pub struct Nodes {
    urls: Vec<String>,
    /// 0: healthy. Otherwise skipped until then; the first caller after
    /// that time probes it.
    down_until_us: Vec<AtomicU64>,
}

impl Nodes {
    pub fn new(urls: Vec<String>) -> Self {
        let down_until_us = urls.iter().map(|_| AtomicU64::new(0)).collect();
        Self {
            urls,
            down_until_us,
        }
    }

    pub fn len(&self) -> usize {
        self.urls.len()
    }

    pub fn url(&self, index: usize) -> &str {
        &self.urls[index % self.urls.len()]
    }

    /// The first usable node from `start` on (round-robin): a healthy one,
    /// or a failed one whose probe is due (claimed by this caller alone).
    /// `start` itself if none is.
    pub fn pick(&self, start: usize) -> usize {
        let now = now_us();
        let count = self.urls.len();
        for offset in 0..count {
            let index = (start + offset) % count;
            let slot = &self.down_until_us[index];
            let until = slot.load(Ordering::Relaxed);
            if until == 0 {
                return index;
            }
            if until <= now
                && slot
                    .compare_exchange(
                        until,
                        now + HOLD_DOWN_US,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_ok()
            {
                return index;
            }
        }
        start % count
    }

    pub fn mark_down(&self, index: usize) {
        self.down_until_us[index % self.urls.len()]
            .store(now_us() + HOLD_DOWN_US, Ordering::Relaxed);
    }

    pub fn mark_up(&self, index: usize) {
        let slot = &self.down_until_us[index % self.urls.len()];
        if slot.load(Ordering::Relaxed) != 0 {
            slot.store(0, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nodes() -> Nodes {
        Nodes::new(vec!["a".into(), "b".into(), "c".into()])
    }

    #[test]
    fn spreads_round_robin() {
        let nodes = nodes();
        assert_eq!(
            (0..4).map(|i| nodes.pick(i)).collect::<Vec<_>>(),
            [0, 1, 2, 0]
        );
    }

    #[test]
    fn skips_a_failed_node_until_it_is_back() {
        let nodes = nodes();
        nodes.mark_down(1);
        assert_eq!(nodes.pick(1), 2);
        assert_eq!(nodes.pick(4), 2);
        nodes.mark_up(1);
        assert_eq!(nodes.pick(1), 1);
    }

    #[test]
    fn one_caller_at_a_time_probes_a_failed_node() {
        let nodes = nodes();
        // Failed long enough ago: the probe is due.
        nodes.down_until_us[1].store(1, Ordering::Relaxed);
        assert_eq!(nodes.pick(1), 1, "the first caller probes it");
        assert_eq!(nodes.pick(1), 2, "the others skip it meanwhile");
    }

    #[test]
    fn with_every_node_down_it_still_tries_one() {
        let nodes = nodes();
        for index in 0..3 {
            nodes.mark_down(index);
        }
        assert_eq!(nodes.pick(2), 2);
    }
}
