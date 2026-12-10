//! One SSE client. It reads `/v1/stream` and, when the stream ends or goes
//! quiet, reconnects to the next node with `Last-Event-ID`, like a browser's
//! `EventSource` behind a load balancer. It records every event of this run.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
    time::Duration,
};

use futures_util::StreamExt;
use serde_json::Value;
use tokio::sync::watch;

use crate::{
    clock::{now_us, since_ms},
    nodes::Nodes,
};

/// One event as the client saw it.
pub struct Received {
    pub seq: u64,
    pub latency_us: u64,
    /// When it arrived, in ms since publishing started.
    pub at_ms: u64,
}

#[derive(Default)]
pub struct StreamReport {
    /// `Err` if the first connection failed (the stream is then left out).
    pub opened: Option<Result<(), String>>,
    pub received: Vec<Received>,
    /// Durable events whose cursor was not above the previous one.
    pub out_of_order: u64,
    /// When the stream ended (node gone, idle timeout), in ms since
    /// publishing started.
    pub drops: Vec<u64>,
    /// When it was open again.
    pub reopens: Vec<u64>,
    /// Connection attempts that failed after the first open.
    pub failed_attempts: u64,
    /// Resumes refused with `400 invalid_last_event_id`: the client had to
    /// start over from the head, so durable events could be missed.
    pub resets: u64,
    pub last_error: Option<String>,
}

/// State shared by every stream.
pub struct Shared {
    pub client: reqwest::Client,
    pub nodes: Nodes,
    pub idle: Duration,
    pub run_id: String,
    /// Streams whose first connection succeeded or failed.
    pub settled: AtomicU64,
    /// Events of this run received by all streams.
    pub received: AtomicU64,
    /// Streams open per user, counted on their first connection.
    pub open_per_user: Vec<AtomicU32>,
    /// Start of publishing (µs since the epoch); 0 before.
    pub epoch_us: AtomicU64,
}

pub struct Spec {
    pub tenant: String,
    pub user: usize,
    pub first_node: usize,
}

enum End {
    Stopped,
    Closed(String),
}

enum OpenError {
    /// The resume cursor was refused: reconnect without one.
    Reset,
    Failed(String),
}

/// Runs one client until `stop` changes.
pub async fn run(shared: Arc<Shared>, spec: Spec, mut stop: watch::Receiver<bool>) -> StreamReport {
    let mut report = StreamReport::default();
    let mut node = spec.first_node;
    // The last `id:` received, sent back as `Last-Event-ID`.
    let mut last_id: Option<u64> = None;
    loop {
        node = shared.nodes.pick(node);
        let opened = tokio::select! {
            _ = stop.changed() => break,
            opened = open(&shared, &spec, node, last_id) => opened,
        };
        match opened {
            Ok(response) => {
                shared.nodes.mark_up(node);
                if report.opened.is_none() {
                    report.opened = Some(Ok(()));
                    if let Some(open) = shared.open_per_user.get(spec.user) {
                        open.fetch_add(1, Ordering::Relaxed);
                    }
                    shared.settled.fetch_add(1, Ordering::Relaxed);
                } else {
                    report.reopens.push(since_ms(&shared.epoch_us));
                }
                match read(&shared, response, &mut report, &mut last_id, &mut stop).await {
                    End::Stopped => break,
                    End::Closed(reason) => {
                        report.drops.push(since_ms(&shared.epoch_us));
                        report.last_error = Some(format!("{}: {reason}", shared.nodes.url(node)));
                    }
                }
            }
            Err(err) if report.opened.is_none() => {
                let message = match err {
                    OpenError::Reset => "resume refused".to_owned(),
                    OpenError::Failed(message) => message,
                };
                report.opened = Some(Err(message));
                shared.settled.fetch_add(1, Ordering::Relaxed);
                return report;
            }
            Err(OpenError::Reset) => {
                report.resets += 1;
                last_id = None;
            }
            Err(OpenError::Failed(message)) => {
                report.failed_attempts += 1;
                report.last_error = Some(message);
                shared.nodes.mark_down(node);
            }
        }
        // Next node, after a short jittered pause (browsers wait the
        // `retry:` hint, 1-5 s by default; a load test wants it quick).
        node += 1;
        let jitter = u64::from(now_us().to_le_bytes()[0]);
        tokio::select! {
            _ = stop.changed() => break,
            () = tokio::time::sleep(Duration::from_millis(100 + jitter)) => {}
        }
    }
    report
}

async fn open(
    shared: &Shared,
    spec: &Spec,
    node: usize,
    last_id: Option<u64>,
) -> Result<reqwest::Response, OpenError> {
    let base = shared.nodes.url(node);
    let mut request = shared.client.get(format!(
        "{base}/v1/stream?tenant={}&user=u{}",
        spec.tenant, spec.user
    ));
    if let Some(id) = last_id {
        request = request.header("last-event-id", id.to_string());
    }
    // Response headers come once the stream is registered (and replayed).
    let response = tokio::time::timeout(shared.idle, request.send())
        .await
        .map_err(|_| OpenError::Failed(format!("{base}: no response within the idle timeout")))?
        .map_err(|err| OpenError::Failed(format!("{base}: {err}")))?;
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let body = response.text().await.unwrap_or_default();
    if status.as_u16() == 400 && body.contains("invalid_last_event_id") {
        return Err(OpenError::Reset);
    }
    Err(OpenError::Failed(format!(
        "{base}: HTTP {status} {}",
        body.trim()
    )))
}

/// One SSE frame being assembled.
#[derive(Default)]
struct Frame {
    id: Option<u64>,
    data: Vec<u8>,
}

async fn read(
    shared: &Shared,
    response: reqwest::Response,
    report: &mut StreamReport,
    last_id: &mut Option<u64>,
    stop: &mut watch::Receiver<bool>,
) -> End {
    let mut body = response.bytes_stream();
    let mut buffer = Vec::new();
    let mut frame = Frame::default();
    loop {
        let chunk = tokio::select! {
            _ = stop.changed() => return End::Stopped,
            chunk = tokio::time::timeout(shared.idle, body.next()) => chunk,
        };
        let chunk = match chunk {
            Err(_) => return End::Closed("silent for the idle timeout".into()),
            Ok(None) => return End::Closed("stream ended".into()),
            Ok(Some(Err(err))) => return End::Closed(err.to_string()),
            Ok(Some(Ok(chunk))) => chunk,
        };
        buffer.extend_from_slice(&chunk);
        let mut start = 0;
        while let Some(end) = buffer[start..].iter().position(|b| *b == b'\n') {
            let mut line = &buffer[start..start + end];
            start += end + 1;
            if let Some(stripped) = line.strip_suffix(b"\r") {
                line = stripped;
            }
            if line.is_empty() {
                dispatch(shared, std::mem::take(&mut frame), report, last_id);
                continue;
            }
            // `:heartbeat` and other comments.
            if line[0] == b':' {
                continue;
            }
            let (field, value) = match line.iter().position(|b| *b == b':') {
                Some(colon) => {
                    let value = &line[colon + 1..];
                    (&line[..colon], value.strip_prefix(b" ").unwrap_or(value))
                }
                None => (line, &b""[..]),
            };
            match field {
                b"id" => {
                    frame.id = std::str::from_utf8(value)
                        .ok()
                        .and_then(|id| id.parse().ok());
                }
                b"data" => {
                    if !frame.data.is_empty() {
                        frame.data.push(b'\n');
                    }
                    frame.data.extend_from_slice(value);
                }
                _ => {}
            }
        }
        buffer.drain(..start);
    }
}

fn dispatch(shared: &Shared, frame: Frame, report: &mut StreamReport, last_id: &mut Option<u64>) {
    if let Some(id) = frame.id {
        // The first frame carries only the connection's position. Every
        // durable event after it must have a higher cursor, across
        // reconnects too.
        if !frame.data.is_empty() && last_id.is_some_and(|last| id <= last) {
            report.out_of_order += 1;
        }
        *last_id = Some(last_id.map_or(id, |last| last.max(id)));
    }
    if frame.data.is_empty() {
        return;
    }
    let Ok(event) = serde_json::from_slice::<Value>(&frame.data) else {
        return;
    };
    let payload = &event["payload"];
    if payload["run"].as_str() != Some(shared.run_id.as_str()) {
        return;
    }
    let (Some(seq), Some(sent_us)) = (payload["seq"].as_u64(), payload["sent_us"].as_u64()) else {
        return;
    };
    shared.received.fetch_add(1, Ordering::Relaxed);
    report.received.push(Received {
        seq,
        latency_us: now_us().saturating_sub(sent_us),
        at_ms: since_ms(&shared.epoch_us),
    });
}
