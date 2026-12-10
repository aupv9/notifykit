//! Which stores and brokers this build can run, by the names `store` and
//! `broker` take in the configuration.
//!
//! [`Backends::builtin`] has what NotifyKit ships. A team on another stack
//! registers its own next to them and runs the same server:
//!
//! ```no_run
//! # use notifykit::memory::MemoryStore as MySqlStore;
//! use notifykit_server::{Backends, Scope};
//!
//! #[derive(Default, serde::Deserialize)]
//! #[serde(default)]
//! struct MySqlSection {
//!     max_events: usize,
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), notifykit_server::RunError> {
//!     let backends = Backends::builtin().store("mysql", Scope::Shared, |ctx| async move {
//!         // `[mysql]` in notifykit.toml, or NOTIFYKIT_MYSQL__* variables.
//!         let section: MySqlSection = ctx.section()?;
//!         Ok::<_, notifykit::BoxError>(MySqlStore::new(section.max_events))
//!     });
//!     notifykit_server::run(backends).await
//! }
//! ```
//!
//! `store = "mysql"` then selects it. A new backend should prove that it
//! keeps the contracts of [`NotificationStore`] or [`EventBroker`] with
//! `notifykit-testkit` (`store_contract_tests!` / `broker_contract_tests!`).

use std::{collections::BTreeMap, fmt, future::Future, pin::Pin, sync::Arc};

use figment::Figment;
use notifykit::{
    BoxError, EventBroker, NotificationStore,
    kafka::KafkaBroker,
    memory::{MemoryBroker, MemoryStore},
    nats::NatsBroker,
    postgres::PostgresStore,
    redis::RedisBroker,
};
use serde::de::DeserializeOwned;

use crate::config::Config;

/// Whether a backend's state is per node or shared by every node.
///
/// Split roles (`role = api`, …) need a shared store and a shared broker,
/// and the server warns about mixing a shared one with a per-node one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope {
    /// Lives in the process: one node only (the in-memory backends).
    Node,
    /// Every node sees the same state (PostgreSQL, Redis, NATS, Kafka, …).
    Shared,
}

/// What a backend's factory gets: the configuration, and its own section.
#[derive(Clone)]
pub struct BackendContext {
    name: String,
    config: Arc<Config>,
    figment: Arc<Figment>,
}

impl BackendContext {
    pub(crate) fn new(name: &str, config: Arc<Config>, figment: Arc<Figment>) -> Self {
        Self {
            name: name.to_owned(),
            config,
            figment,
        }
    }

    /// The name the backend was registered and selected under.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The whole server configuration.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// The backend's own section: `[<name>]` in the configuration file, and
    /// `NOTIFYKIT_<NAME>__*` variables over it, or `T::default()` when
    /// neither is there.
    pub fn section<T: DeserializeOwned + Default>(&self) -> Result<T, BoxError> {
        if !self.figment.contains(&self.name) {
            return Ok(T::default());
        }
        self.figment
            .extract_inner(&self.name)
            .map_err(|err| format!("[{}]: {err}", self.name).into())
    }
}

impl fmt::Debug for BackendContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BackendContext")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

type Made<T> = Pin<Box<dyn Future<Output = Result<Arc<T>, BoxError>> + Send>>;
type Factory<T> = Arc<dyn Fn(BackendContext) -> Made<T> + Send + Sync>;

struct Entry<T: ?Sized> {
    scope: Scope,
    make: Factory<T>,
}

impl<T: ?Sized> Clone for Entry<T> {
    fn clone(&self) -> Self {
        Self {
            scope: self.scope,
            make: Arc::clone(&self.make),
        }
    }
}

/// The stores and brokers a server can be configured with, by name.
#[derive(Clone, Default)]
pub struct Backends {
    stores: BTreeMap<String, Entry<dyn NotificationStore>>,
    brokers: BTreeMap<String, Entry<dyn EventBroker>>,
}

impl Backends {
    /// None at all; see [`builtin`](Self::builtin).
    pub fn new() -> Self {
        Self::default()
    }

    /// What NotifyKit ships: stores `memory` and `postgres`; brokers
    /// `memory`, `redis`, `nats` and `kafka`. Each reads its section of
    /// [`Config`] (`[postgres]`, `[redis]`, …).
    pub fn builtin() -> Self {
        Self::new()
            .store("memory", Scope::Node, |ctx| async move {
                Ok::<_, BoxError>(MemoryStore::new(ctx.config().memory.store_max_events))
            })
            .store("postgres", Scope::Shared, |ctx| async move {
                PostgresStore::connect(ctx.config().postgres.store_config()).await
            })
            .broker("memory", Scope::Node, |ctx| async move {
                Ok::<_, BoxError>(MemoryBroker::new(ctx.config().memory.broker_capacity))
            })
            .broker("redis", Scope::Shared, |ctx| async move {
                RedisBroker::connect(ctx.config().redis.broker_config()).await
            })
            .broker("nats", Scope::Shared, |ctx| async move {
                NatsBroker::connect(ctx.config().nats.broker_config()).await
            })
            .broker("kafka", Scope::Shared, |ctx| async move {
                KafkaBroker::connect(ctx.config().kafka.broker_config()).await
            })
    }

    /// Registers a store as `store = "<name>"`, replacing one already
    /// registered under that name. `make` runs once, at startup.
    ///
    /// # Panics
    ///
    /// If `name` isn't a lowercase identifier (`a-z`, `0-9`, `_`), which
    /// `NOTIFYKIT_<NAME>__*` variables couldn't address, or is one of the
    /// server's own sections (`auth`, `engine`, …), which `ctx.section()`
    /// would read instead.
    pub fn store<F, Fut, S, E>(mut self, name: impl Into<String>, scope: Scope, make: F) -> Self
    where
        F: Fn(BackendContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<S, E>> + Send + 'static,
        S: NotificationStore,
        E: Into<BoxError>,
    {
        let make: Factory<dyn NotificationStore> = Arc::new(move |ctx| {
            let made = make(ctx);
            Box::pin(async move {
                let store = made.await.map_err(Into::into)?;
                Ok(Arc::new(store) as Arc<dyn NotificationStore>)
            })
        });
        self.stores
            .insert(checked(name.into()), Entry { scope, make });
        self
    }

    /// Registers a broker as `broker = "<name>"`; see [`store`](Self::store).
    ///
    /// # Panics
    ///
    /// As [`store`](Self::store).
    pub fn broker<F, Fut, B, E>(mut self, name: impl Into<String>, scope: Scope, make: F) -> Self
    where
        F: Fn(BackendContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<B, E>> + Send + 'static,
        B: EventBroker,
        E: Into<BoxError>,
    {
        let make: Factory<dyn EventBroker> = Arc::new(move |ctx| {
            let made = make(ctx);
            Box::pin(async move {
                let broker = made.await.map_err(Into::into)?;
                Ok(Arc::new(broker) as Arc<dyn EventBroker>)
            })
        });
        self.brokers
            .insert(checked(name.into()), Entry { scope, make });
        self
    }

    /// Registered store names, sorted.
    pub fn store_names(&self) -> impl Iterator<Item = &str> {
        self.stores.keys().map(String::as_str)
    }

    /// Registered broker names, sorted.
    pub fn broker_names(&self) -> impl Iterator<Item = &str> {
        self.brokers.keys().map(String::as_str)
    }

    /// The scope of the store registered as `name`.
    pub fn store_scope(&self, name: &str) -> Option<Scope> {
        self.stores.get(name).map(|entry| entry.scope)
    }

    /// The scope of the broker registered as `name`.
    pub fn broker_scope(&self, name: &str) -> Option<Scope> {
        self.brokers.get(name).map(|entry| entry.scope)
    }

    /// The configured store and broker: both registered, and their scopes
    /// fit the node's roles.
    pub(crate) fn resolve(&self, config: &Config) -> Result<(Scope, Scope), String> {
        let store = self
            .store_scope(&config.store)
            .ok_or_else(|| unavailable("store", &config.store, self.store_names()))?;
        let broker = self
            .broker_scope(&config.broker)
            .ok_or_else(|| unavailable("broker", &config.broker, self.broker_names()))?;
        config.check_roles(store, broker)?;
        Ok((store, broker))
    }

    pub(crate) async fn make_store(
        &self,
        ctx: BackendContext,
    ) -> Result<Arc<dyn NotificationStore>, BoxError> {
        let entry = self
            .stores
            .get(ctx.name())
            .ok_or_else(|| unavailable("store", ctx.name(), self.store_names()))?;
        (entry.make)(ctx).await
    }

    pub(crate) async fn make_broker(
        &self,
        ctx: BackendContext,
    ) -> Result<Arc<dyn EventBroker>, BoxError> {
        let entry = self
            .brokers
            .get(ctx.name())
            .ok_or_else(|| unavailable("broker", ctx.name(), self.broker_names()))?;
        (entry.make)(ctx).await
    }
}

impl fmt::Debug for Backends {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Backends")
            .field("stores", &self.store_names().collect::<Vec<_>>())
            .field("brokers", &self.broker_names().collect::<Vec<_>>())
            .finish()
    }
}

/// Top-level configuration keys that aren't a backend's own section.
const RESERVED: &[&str] = &[
    "role", "listen", "broker", "store", "engine", "sse", "auth", "metrics", "tracing", "grpc",
    "cors", "channels", "config",
];

fn checked(name: String) -> String {
    let valid = !name.is_empty()
        && name
            .chars()
            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_');
    assert!(
        valid,
        "backend name {name:?}: use a-z, 0-9 and _ so NOTIFYKIT_<NAME>__* can configure it"
    );
    assert!(
        !RESERVED.contains(&name.as_str()),
        "backend name {name:?} is a section of the server's own configuration; pick another"
    );
    name
}

fn unavailable<'a>(kind: &str, name: &str, available: impl Iterator<Item = &'a str>) -> String {
    let available: Vec<_> = available.collect();
    format!(
        "{kind} = {name:?} is not available in this build; available: {}",
        if available.is_empty() {
            "none".to_owned()
        } else {
            available.join(", ")
        }
    )
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;
    use crate::config::RoleSet;

    #[derive(Debug, Default, Deserialize, PartialEq)]
    #[serde(default)]
    struct Section {
        url: String,
        pool: u32,
    }

    fn context(name: &str, figment: Figment) -> BackendContext {
        let config: Config = figment.extract().unwrap();
        BackendContext::new(name, Arc::new(config), Arc::new(figment))
    }

    #[test]
    fn builtin_names_and_scopes() {
        let backends = Backends::builtin();
        assert_eq!(
            backends.store_names().collect::<Vec<_>>(),
            ["memory", "postgres"]
        );
        assert_eq!(
            backends.broker_names().collect::<Vec<_>>(),
            ["kafka", "memory", "nats", "redis"]
        );
        assert_eq!(backends.store_scope("memory"), Some(Scope::Node));
        assert_eq!(backends.store_scope("postgres"), Some(Scope::Shared));
        assert_eq!(backends.broker_scope("memory"), Some(Scope::Node));
        for shared in ["redis", "nats", "kafka"] {
            assert_eq!(backends.broker_scope(shared), Some(Scope::Shared));
        }
    }

    #[test]
    fn unknown_names_list_what_is_available() {
        let backends = Backends::builtin();
        let config = Config {
            store: "mysql".into(),
            ..Config::default()
        };
        assert_eq!(
            backends.resolve(&config).unwrap_err(),
            "store = \"mysql\" is not available in this build; available: memory, postgres"
        );
        let config = Config {
            broker: "rabbitmq".into(),
            ..Config::default()
        };
        assert_eq!(
            backends.resolve(&config).unwrap_err(),
            "broker = \"rabbitmq\" is not available in this build; available: kafka, memory, \
             nats, redis"
        );
        assert!(
            Backends::new()
                .resolve(&Config::default())
                .unwrap_err()
                .ends_with("available: none")
        );
        assert_eq!(
            Backends::builtin().resolve(&Config::default()).unwrap(),
            (Scope::Node, Scope::Node)
        );
    }

    #[test]
    fn registering_a_name_again_replaces_it() {
        let backends = Backends::builtin().store("postgres", Scope::Node, |_| async {
            Ok::<_, BoxError>(MemoryStore::new(1))
        });
        assert_eq!(backends.store_scope("postgres"), Some(Scope::Node));
        assert_eq!(backends.store_names().count(), 2);
    }

    #[test]
    #[should_panic(expected = "NOTIFYKIT_<NAME>__")]
    fn names_must_be_addressable_by_environment_variables() {
        let _ = Backends::new().store("My-SQL", Scope::Shared, |_| async {
            Ok::<_, BoxError>(MemoryStore::new(1))
        });
    }

    #[test]
    #[should_panic(expected = "the server's own configuration")]
    fn names_must_not_be_the_servers_own_sections() {
        let _ = Backends::new().broker("auth", Scope::Shared, |_| async {
            Ok::<_, BoxError>(MemoryBroker::new(1))
        });
    }

    /// Every top-level key of `Config` that isn't a built-in backend's
    /// section is reserved, so the list can't fall behind the config.
    #[test]
    fn reserved_names_cover_the_configuration() {
        let config = serde_json::to_value(Config::default()).unwrap();
        let backends = Backends::builtin();
        for key in config.as_object().unwrap().keys() {
            let a_backend = backends.store_names().any(|name| name == key)
                || backends.broker_names().any(|name| name == key);
            assert!(
                a_backend || RESERVED.contains(&key.as_str()),
                "{key} is neither a backend's section nor reserved"
            );
        }
    }

    #[test]
    fn split_roles_need_shared_backends_whatever_their_names() {
        let backends = Backends::builtin()
            .store("mysql", Scope::Shared, |_| async {
                Ok::<_, BoxError>(MemoryStore::new(1))
            })
            .broker("local", Scope::Node, |_| async {
                Ok::<_, BoxError>(MemoryBroker::new(1))
            });
        let gateway = |store: &str, broker: &str| Config {
            role: RoleSet::parse("gateway").unwrap(),
            store: store.into(),
            broker: broker.into(),
            ..Config::default()
        };
        let err = backends.resolve(&gateway("memory", "redis")).unwrap_err();
        assert!(err.contains("needs a shared store"), "{err}");
        let err = backends.resolve(&gateway("mysql", "local")).unwrap_err();
        assert!(err.contains("needs a shared broker"), "{err}");
        assert_eq!(
            backends.resolve(&gateway("mysql", "redis")).unwrap(),
            (Scope::Shared, Scope::Shared)
        );
    }

    #[test]
    #[allow(clippy::result_large_err)] // the closure's type is figment::Jail's
    fn sections_come_from_the_file_and_the_environment() {
        figment::Jail::expect_with(|jail| {
            // What the server reads: the file, then the environment.
            let figment = Config::figment;
            let absent = context("mysql", figment());
            assert_eq!(absent.section::<Section>().unwrap(), Section::default());

            jail.create_file(
                "notifykit.toml",
                "store = \"mysql\"\n[mysql]\nurl = \"mysql://db/notify\"\npool = 4\n",
            )?;
            let from_file = context("mysql", figment());
            assert_eq!(from_file.name(), "mysql");
            assert_eq!(from_file.config().store, "mysql");
            assert_eq!(
                from_file.section::<Section>().unwrap(),
                Section {
                    url: "mysql://db/notify".into(),
                    pool: 4
                }
            );

            jail.set_env("NOTIFYKIT_MYSQL__POOL", "16");
            let overridden = context("mysql", figment());
            assert_eq!(
                overridden.section::<Section>().unwrap(),
                Section {
                    url: "mysql://db/notify".into(),
                    pool: 16
                }
            );
            // Another backend's section is not this one's.
            assert_eq!(
                context("other", figment()).section::<Section>().unwrap(),
                Section::default()
            );

            jail.set_env("NOTIFYKIT_MYSQL__POOL", "many");
            let invalid = context("mysql", figment()).section::<Section>();
            assert!(invalid.unwrap_err().to_string().starts_with("[mysql]: "));
            Ok(())
        });
    }
}
