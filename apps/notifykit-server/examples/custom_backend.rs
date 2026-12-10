//! A server binary with one more store, next to the ones NotifyKit ships. A
//! team on another stack writes the same few lines around its own backend
//! crate (a `MySqlStore`, a `RabbitMqBroker`, …) instead of forking the
//! server.
//!
//! ```sh
//! NOTIFYKIT_STORE=capped NOTIFYKIT_CAPPED__MAX_EVENTS=1000 \
//!   cargo run -p notifykit-server --example custom_backend
//! ```

use notifykit::{BoxError, memory::MemoryStore};
use notifykit_server::{Backends, Scope};
use serde::Deserialize;

/// `[capped]` in notifykit.toml, or `NOTIFYKIT_CAPPED__*`.
#[derive(Deserialize)]
#[serde(default)]
struct Capped {
    max_events: usize,
}

impl Default for Capped {
    fn default() -> Self {
        Self { max_events: 10_000 }
    }
}

#[tokio::main]
async fn main() -> Result<(), notifykit_server::RunError> {
    let backends = Backends::builtin().store("capped", Scope::Node, |ctx| async move {
        let section: Capped = ctx.section()?;
        Ok::<_, BoxError>(MemoryStore::new(section.max_events))
    });
    notifykit_server::run(backends).await
}
