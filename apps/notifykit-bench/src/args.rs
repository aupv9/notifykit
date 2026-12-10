//! Command-line flags, as `--flag value` pairs.

use std::{
    env,
    time::{SystemTime, UNIX_EPOCH},
};

pub const USAGE: &str = "\
usage: notifykit-bench [--flag value]...
       notifykit-bench leader --metrics <url>[,<url>...]

Load (the default):
  --url <url>[,<url>...]   nodes serving streams; streams are spread over them
                           round-robin (default http://127.0.0.1:8080)
  --publish-url <url>,...  nodes accepting publishes (default: --url)
  --connections <n>        SSE streams to open (1000)
  --users <n>              users u0..u<n-1>, round-robin over streams (1000)
  --tenants <n>            users spread over tenants bench0.. (1)
  --rate <n>               notifications per second (1000)
  --duration <s>           seconds of publishing (10)
  --target user|broadcast  one user per notification, or a tenant's users (user)
  --delivery ephemeral|durable                                      (ephemeral)
  --payload-bytes <n>      padding added to each payload (0)
  --batch <n>              streams opened at once (100)
  --drain <s>              most seconds to wait for the tail (10)
  --idle-timeout <s>       a stream silent this long (no event, no heartbeat)
                           is reconnected elsewhere (45)
  --wait <s>               seconds to wait for every node's /healthz (30)
  --timeline <s>           print a timeline in buckets of <s> seconds (0: off)
  --run-id <id>            prefix of idempotency keys (unique per run)
  --json true              end with a `RESULT {json}` line

leader: print the metrics URL of the node holding the relay lease.";

pub enum Command {
    Load(Box<Args>),
    /// Print the node whose `notifykit_relay_leader` gauge is 1.
    Leader {
        metrics: Vec<String>,
    },
}

/// `--delivery`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    Ephemeral,
    /// Stored, with an idempotency key: nothing may go missing, and any
    /// failed publish can be retried.
    Durable,
}

impl Delivery {
    /// As the API spells it (`delivery_mode`).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ephemeral => "ephemeral",
            Self::Durable => "durable",
        }
    }
}

pub struct Args {
    /// Nodes serving `/v1/stream`.
    pub urls: Vec<String>,
    /// Nodes accepting `POST /v1/notifications`.
    pub publish_urls: Vec<String>,
    pub connections: usize,
    pub users: usize,
    pub rate: u64,
    pub duration: u64,
    pub broadcast: bool,
    pub delivery: Delivery,
    /// Streams opened at once. Keep it under the server's listen backlog
    /// (`somaxconn`: 128 on macOS), or SYNs are dropped and those streams
    /// time out instead of opening.
    pub batch: usize,
    /// Users are spread over tenants `bench0..`. Durable writes are
    /// serialized per tenant, so this shows per-tenant vs total throughput.
    pub tenants: usize,
    pub drain: u64,
    pub idle_timeout: u64,
    pub wait: u64,
    pub timeline: u64,
    pub payload_bytes: usize,
    pub run_id: String,
    pub json: bool,
}

/// Comma-separated URLs without trailing slashes.
fn urls(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(|url| url.trim().trim_end_matches('/').to_owned())
        .filter(|url| !url.is_empty())
        .collect()
}

fn number<T: std::str::FromStr>(flag: &str, value: &str) -> Result<T, String> {
    value
        .parse()
        .map_err(|_| format!("{flag} expects a number, got {value:?}"))
}

pub fn parse() -> Result<Command, String> {
    let mut raw: Vec<String> = env::args().skip(1).collect();
    if raw.iter().any(|arg| arg == "--help" || arg == "-h") {
        return Err(String::new());
    }
    if raw.first().is_some_and(|arg| arg == "leader") {
        raw.remove(0);
        let mut metrics = Vec::new();
        for pair in raw.chunks(2) {
            match pair {
                [flag, value] if flag == "--metrics" => metrics = urls(value),
                other => return Err(format!("leader: unexpected {other:?}")),
            }
        }
        if metrics.is_empty() {
            return Err("leader: --metrics is required".into());
        }
        return Ok(Command::Leader { metrics });
    }

    let started = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let mut args = Args {
        urls: vec!["http://127.0.0.1:8080".into()],
        publish_urls: Vec::new(),
        connections: 1000,
        users: 1000,
        rate: 1000,
        duration: 10,
        broadcast: false,
        delivery: Delivery::Ephemeral,
        batch: 100,
        tenants: 1,
        drain: 10,
        idle_timeout: 45,
        wait: 30,
        timeline: 0,
        payload_bytes: 0,
        run_id: format!("run{:x}", started.as_millis()),
        json: false,
    };
    for pair in raw.chunks(2) {
        let [flag, value] = pair else {
            return Err(format!("expected --flag value pairs, got {pair:?}"));
        };
        let flag = flag.as_str();
        match flag {
            "--url" => args.urls = urls(value),
            "--publish-url" => args.publish_urls = urls(value),
            "--connections" => args.connections = number(flag, value)?,
            "--users" => args.users = number(flag, value)?,
            "--tenants" => args.tenants = number(flag, value)?,
            "--rate" => args.rate = number(flag, value)?,
            "--duration" => args.duration = number(flag, value)?,
            "--target" => {
                args.broadcast = match value.as_str() {
                    "user" => false,
                    "broadcast" => true,
                    other => return Err(format!("--target: user or broadcast, not {other:?}")),
                }
            }
            "--delivery" => {
                args.delivery = match value.as_str() {
                    "ephemeral" => Delivery::Ephemeral,
                    "durable" => Delivery::Durable,
                    other => {
                        return Err(format!("--delivery: ephemeral or durable, not {other:?}"));
                    }
                }
            }
            "--payload-bytes" => args.payload_bytes = number(flag, value)?,
            "--batch" => args.batch = number(flag, value)?,
            "--drain" => args.drain = number(flag, value)?,
            "--idle-timeout" => args.idle_timeout = number(flag, value)?,
            "--wait" => args.wait = number(flag, value)?,
            "--timeline" => args.timeline = number(flag, value)?,
            "--run-id" => args.run_id = value.clone(),
            "--json" => args.json = value == "true",
            other => return Err(format!("unknown flag {other}")),
        }
    }
    if args.urls.is_empty() {
        return Err("--url needs at least one URL".into());
    }
    if args.publish_urls.is_empty() {
        args.publish_urls = args.urls.clone();
    }
    if args.rate == 0 {
        return Err("--rate must be at least 1".into());
    }
    args.users = args.users.clamp(1, args.connections.max(1));
    args.tenants = args.tenants.clamp(1, args.users);
    args.batch = args.batch.max(1);
    args.idle_timeout = args.idle_timeout.max(1);
    Ok(Command::Load(Box::new(args)))
}
