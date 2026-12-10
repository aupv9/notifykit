//! The publisher: an open-loop rate (sends don't wait for earlier answers,
//! so a slow server shows up as latency, not as a lower rate), spread over
//! the nodes, retrying on the next node like a producer behind a load
//! balancer.
//!
//! Durable notifications carry an idempotency key, so any failure is
//! retried: a lost answer to a stored notification comes back as
//! `"duplicate": true`. Ephemeral ones have no such guarantee and are only
//! retried when the request surely wasn't processed (connection refused,
//! 503).

use std::{sync::Arc, time::Duration};

use serde_json::Value;

use crate::{args::Delivery, clock::now_us, nodes::Nodes};

pub struct Outcome {
    pub accepted: bool,
    /// Accepted as a duplicate of an earlier attempt.
    pub duplicate: bool,
    pub attempts: u32,
    /// From the first attempt to the answer.
    pub latency_us: u64,
    /// When it was sent, in ms since publishing started.
    pub at_ms: u64,
    pub error: Option<String>,
}

pub async fn publish(
    client: reqwest::Client,
    nodes: Arc<Nodes>,
    first: usize,
    body: Value,
    delivery: Delivery,
    at_ms: u64,
) -> Outcome {
    let started = now_us();
    let mut outcome = Outcome {
        accepted: false,
        duplicate: false,
        attempts: 0,
        latency_us: 0,
        at_ms,
        error: None,
    };
    let max_attempts = (nodes.len() * 2).max(3);
    for attempt in 0..max_attempts {
        if attempt > 0 {
            let pause = 50 * u64::try_from(attempt).unwrap_or(u64::MAX);
            tokio::time::sleep(Duration::from_millis(pause)).await;
        }
        let index = nodes.pick(first + attempt);
        let url = nodes.url(index);
        outcome.attempts += 1;
        let retry = match client
            .post(format!("{url}/v1/notifications"))
            .json(&body)
            .send()
            .await
        {
            Ok(response) if response.status().as_u16() == 202 => {
                let receipt: Value = response.json().await.unwrap_or_default();
                nodes.mark_up(index);
                outcome.accepted = true;
                outcome.duplicate = receipt["duplicate"].as_bool().unwrap_or(false);
                outcome.error = None;
                break;
            }
            Ok(response) => {
                let status = response.status();
                let text = response.text().await.unwrap_or_default();
                outcome.error = Some(format!("{url}: HTTP {status} {}", text.trim()));
                // 503: shutting down or a backend unavailable; nothing kept.
                status.as_u16() == 503
            }
            Err(err) => {
                outcome.error = Some(format!("{url}: {err}"));
                err.is_connect() || delivery == Delivery::Durable
            }
        };
        if !retry {
            break;
        }
        nodes.mark_down(index);
    }
    outcome.latency_us = now_us().saturating_sub(started);
    outcome
}
