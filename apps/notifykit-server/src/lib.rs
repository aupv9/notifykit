//! The standalone NotifyKit server, as a library: [`run`] is the whole
//! `notifykit-server` binary, and [`Backends`] says which stores and brokers
//! it can be configured with.
//!
//! The binary is
//!
//! ```no_run
//! #[tokio::main]
//! async fn main() -> Result<(), notifykit_server::RunError> {
//!     notifykit_server::run(notifykit_server::Backends::builtin()).await
//! }
//! ```
//!
//! and a team on another stack registers its own store or broker next to
//! the built-in ones instead of forking the server; see [`backends`].
//!
//! Broker: in-memory (one node), or Redis, NATS or Kafka (several nodes).
//! Store: in-memory (one node) or PostgreSQL (several nodes).
//! Several nodes need both a shared broker and a shared store. `--role` (or
//! `role`) runs only part of the server: `api`, `gateway`, `worker`.
//!
//! * `POST /v1/notifications` — accept a notification
//! * `GET  /v1/stream`        — SSE stream for one user
//! * `GET  /v1/ws`            — the same over a WebSocket
//! * `/v1/inbox…`             — the user's inbox and read state
//! * `/v1/devices…`           — the user's push devices
//! * `/v1/webhooks…`          — tenants' own webhook endpoints
//! * `GET  /v1/notifications/{id}/deliveries` — external delivery report
//! * `GET  /v1/openapi.json`  — the HTTP API (OpenAPI 3.1)
//! * `GET  /healthz`          — liveness/readiness
//! * `GET  /metrics`          — Prometheus, on the separate `metrics.listen` port
//! * gRPC `notifykit.v1.Notifications` (Publish, Subscribe) on `grpc.listen`
//!
//! `notifykit-server check-push` tries the push credentials and exits.

pub mod backends;
mod check_push;
pub mod config;
mod error;
mod roles;

use std::{future::Future, net::SocketAddr, sync::Arc, time::Duration};

use axum::{
    Router,
    extract::{Request, State},
    http::{StatusCode, header},
    middleware,
    routing::get,
};
use figment::{Figment, providers::Serialized};
use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};
use notifykit::{
    NotifyKit, Roles,
    auth::JwtVerifier,
    axum::{
        Authenticator, InsecureDevAuthenticator, JwtAuth, PublishAuthorizer, StreamConfig,
        delivery_report_router, devices_router, inbox_router, metrics::track_http,
        openapi::openapi_router, publish_router, stream_router_with_config, webhooks_router,
        websocket_router_with_config,
    },
    email::EmailChannel,
    grpc::{GrpcConfig, tonic},
    push::PushChannel,
    webhook::{WebhookChannel, WebhookConfig},
    webhooks::WebhookAdmin,
};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tower_http::trace::TraceLayer;
use tracing::{info, warn};
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

pub use crate::{
    backends::{BackendContext, Backends, Scope},
    config::Config,
    error::RunError,
};
pub use figment;
pub use notifykit::BoxError;

use crate::{config::AuthMode, roles::Command};

/// The `notifykit-server` command line: serves (`[serve] [--role …]`), or
/// `check-push`, `--help`, `--version`, with `backends` as the stores and
/// brokers `store` and `broker` may name. Loads the configuration, sets up
/// logging, tracing and metrics (process-wide), and serves until SIGINT or
/// SIGTERM.
pub async fn run(backends: Backends) -> Result<(), RunError> {
    command(backends).await.map_err(RunError::from)
}

/// [`run`], with errors of any type.
async fn command(backends: Backends) -> Result<(), BoxError> {
    let role = match roles::parse_args(std::env::args().skip(1)) {
        Ok(Command::Serve { role }) => role,
        Ok(Command::Help) => {
            println!("{}", roles::USAGE);
            return Ok(());
        }
        Ok(Command::Version) => {
            println!("notifykit-server {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        Ok(Command::CheckPush(check)) => return check_push::run(&check).await,
        Err(err) => return Err(err.into()),
    };
    // Loaded before logging is set up, because it decides whether traces
    // are exported; errors are printed by `main`'s error return.
    let mut figment = Config::figment();
    if let Some(role) = role {
        figment = figment.merge(Serialized::default("role", role));
    }
    let config: Config = figment.extract().map_err(Box::new)?;
    backends.resolve(&config)?;
    let tracer_provider = init_tracing(&config.tracing)?;
    raise_open_file_limit();

    // Installed before the engine exists, so no early measurement is lost.
    let metrics = if config.metrics.enabled {
        Some(install_metrics()?)
    } else {
        None
    };
    let server = Server::start(figment, &backends, shutdown_signal()).await?;
    let metrics_server = match metrics {
        Some(handle) => Some(serve_metrics(handle, config.metrics.listen).await?),
        None => None,
    };
    server.wait().await?;
    if let Some(metrics_server) = metrics_server {
        metrics_server.abort();
    }
    if let Some(provider) = tracer_provider {
        // Flush spans still in the batch queue.
        if let Err(err) = provider.shutdown() {
            warn!(%err, "flushing traces at shutdown failed");
        }
    }
    info!("stopped");
    Ok(())
}

/// Containers usually start with a soft limit of 1,024 open files, far below
/// their hard limit, and every client connection holds a socket: left
/// there, a node stops accepting connections at about a thousand. The soft
/// limit goes up to the hard one, as Go's runtime and most proxies do.
fn raise_open_file_limit() {
    #[cfg(unix)]
    match rlimit::increase_nofile_limit(u64::MAX) {
        Ok(limit) => info!(limit, "open file limit"),
        Err(err) => warn!(%err, "could not raise the open file limit"),
    }
}

/// A running server: the engine and its HTTP (and gRPC) listeners.
///
/// [`run`] is this plus the command line and the process-wide setup;
/// embedding applications and tests start one directly.
pub struct Server {
    notify: NotifyKit,
    local_addr: SocketAddr,
    grpc_addr: Option<SocketAddr>,
    http: JoinHandle<std::io::Result<()>>,
    grpc: Option<JoinHandle<Result<(), tonic::transport::Error>>>,
}

impl Server {
    /// Builds the engine from `figment` (see [`Config::figment`]) with the
    /// store and broker it names in `backends`, binds the listeners and
    /// serves. When `shutdown` completes, open streams are closed and the
    /// listeners stop; [`wait`](Self::wait) for that.
    ///
    /// Doesn't set up logging or metrics recorders: those are process-wide,
    /// and [`run`] does it.
    pub async fn start(
        figment: Figment,
        backends: &Backends,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> Result<Self, BoxError> {
        let config: Config = figment.extract().map_err(Box::new)?;
        let (store_scope, broker_scope) = backends.resolve(&config)?;
        let role = config.role;
        info!(?config, "starting notifykit-server");

        match (broker_scope, store_scope) {
            (Scope::Shared, Scope::Node) => warn!(
                broker = %config.broker,
                store = %config.store,
                "a shared broker with a store that keeps its state per node: run ONE replica \
                 if you send durable notifications. Each replica keeps its own store, and \
                 cursors from different stores are not comparable, so with several replicas \
                 durable events can be skipped or missing on replay. Ephemeral routing across \
                 replicas is fine. Use a shared store (e.g. postgres) for several replicas."
            ),
            (Scope::Node, Scope::Shared) => warn!(
                broker = %config.broker,
                store = %config.store,
                "a shared store with a broker that only delivers within one node: run ONE \
                 replica. Only the replica holding the relay lease publishes durable events, \
                 and a per-node broker delivers them to that replica's clients only. Use a \
                 shared broker (e.g. redis, nats or kafka) for several replicas."
            ),
            _ => {}
        }

        let config = Arc::new(config);
        let figment = Arc::new(figment);
        let context =
            |name: &str| BackendContext::new(name, Arc::clone(&config), Arc::clone(&figment));
        let store = backends.make_store(context(&config.store)).await?;
        let broker = backends.make_broker(context(&config.broker)).await?;
        // Tenants' webhook endpoints live in the store; the channel and the
        // API need it before the engine owns it.
        let tenant_endpoints = store.webhook_endpoints();
        let builder = NotifyKit::builder()
            .config(config.engine.clone())
            .roles(Roles {
                gateway: role.gateway,
                worker: role.worker,
            })
            .storage_arc(store)
            .broker_arc(broker);
        let tenant_webhooks = config.channels.tenant_webhooks.clone();
        let webhook_admin = tenant_endpoints
            .filter(|_| tenant_webhooks.enabled)
            .map(|store| WebhookAdmin::new(store, tenant_webhooks.policy()));
        let mut builder = builder.delivery_config(config.channels.delivery_config());
        let mut channels = Vec::new();
        // API nodes route notifications to channels; workers send them. Gateways
        // need neither.
        let channel_roles = role.api || role.worker;
        let static_webhooks = config.channels.webhook_config();
        if channel_roles && (static_webhooks.is_some() || webhook_admin.is_some()) {
            let mut webhooks =
                WebhookChannel::new(static_webhooks.unwrap_or_else(|| WebhookConfig {
                    endpoints: Vec::new(),
                    timeout: Duration::from_millis(config.channels.webhook_timeout_ms.max(1)),
                }))?;
            if let Some(admin) = &webhook_admin {
                webhooks = webhooks
                    .with_tenant_endpoints(Arc::clone(admin.store()), admin.policy().clone())?;
            }
            builder = builder.channel(webhooks);
            channels.push("webhook");
        }
        if tenant_webhooks.enabled && tenant_webhooks.allow_private_networks {
            warn!(
                "channels.tenant_webhooks.allow_private_networks = true: tenants can make this \
                 server call addresses inside your network"
            );
        }
        if let Some(email) = config.channels.email.clone().filter(|_| channel_roles) {
            builder = builder.channel(EmailChannel::new(email)?);
            channels.push("email");
        }
        if let Some(push) = config.channels.push_config().filter(|_| channel_roles) {
            builder = builder.channel(PushChannel::new(push)?);
            channels.push("push");
        }
        if !channels.is_empty() && role.worker && !config.channels.worker {
            warn!(
                "channels.worker = false: this node queues external deliveries but never sends \
                 them; make sure another node runs workers"
            );
        }
        let notify = builder.build().await?;
        for name in ["api", "gateway", "worker"] {
            let on = role.names().contains(&name);
            metrics::gauge!("notifykit_node_role", "role" => name).set(if on { 1.0 } else { 0.0 });
        }
        info!(?role, relay = ?notify.relay_status(), ?channels, "engine started");

        let (users, publishers): (Arc<dyn Authenticator>, Arc<dyn PublishAuthorizer>) = match config
            .auth
            .mode
        {
            AuthMode::Dev => {
                let exposed = std::iter::once(config.listen)
                    .chain(config.grpc.enabled.then_some(config.grpc.listen))
                    .find(|addr| !addr.ip().is_loopback());
                if let Some(addr) = exposed
                    && !config.auth.allow_insecure_dev
                {
                    return Err(format!(
                            "auth.mode = dev trusts any client and lets anyone publish; refusing to \
                             listen on {addr}. Set auth.mode = jwt, or auth.allow_insecure_dev = true \
                             for a throwaway environment."
                        )
                        .into());
                }
                warn!(
                    "auth.mode = dev: clients choose their own identity and anyone can publish; \
                         do not expose this server"
                );
                let dev = Arc::new(InsecureDevAuthenticator);
                (dev.clone(), dev)
            }
            AuthMode::Jwt => {
                let verifier = JwtVerifier::new(config.auth.jwt_config()?).await?;
                info!(?verifier, "verifying bearer tokens");
                let jwt = Arc::new(JwtAuth::with_sources(verifier, config.auth.token_sources()));
                (jwt.clone(), jwt)
            }
        };
        let cors = config.cors.layer()?;
        let stream_config = StreamConfig {
            allowed_origins: config.cors.allowed_origins.clone(),
            ..config.sse.stream_config()
        };
        let mut v1 = Router::new();
        if role.api {
            v1 = v1
                .merge(publish_router(notify.clone(), publishers.clone()))
                .merge(inbox_router(notify.clone(), users.clone()))
                .merge(devices_router(notify.clone(), users.clone()))
                .merge(delivery_report_router(notify.clone(), publishers.clone()))
                .merge(openapi_router());
            if let Some(admin) = webhook_admin.clone() {
                v1 = v1.merge(webhooks_router(admin, publishers.clone()));
            }
        }
        if role.gateway {
            v1 = v1
                .merge(stream_router_with_config(
                    notify.clone(),
                    users.clone(),
                    stream_config.clone(),
                ))
                .merge(websocket_router_with_config(
                    notify.clone(),
                    users.clone(),
                    stream_config,
                ));
        }
        let app = Router::new()
            .nest("/v1", v1)
            .route("/healthz", get(health).with_state(notify.clone()))
            // After routing, so the `route` label is the template, not the path.
            .route_layer(middleware::from_fn(track_http))
            // The default span records the full URI; streams may carry
            // `?access_token=`, so only the path is logged.
            .layer(
                TraceLayer::new_for_http().make_span_with(|request: &Request| {
                    let span = tracing::info_span!(
                        "request",
                        method = %request.method(),
                        path = %request.uri().path(),
                    );
                    // Continue the caller's trace (W3C Trace Context), so a
                    // publish shows up inside the business request that sent it.
                    if let Some(traceparent) = request
                        .headers()
                        .get("traceparent")
                        .and_then(|value| value.to_str().ok())
                    {
                        notifykit::trace::continue_from(&span, traceparent);
                    }
                    span
                }),
            );
        // Outermost: preflight requests are answered before anything else runs.
        let app = match cors {
            Some(cors) => app.layer(cors),
            None => app,
        };

        let listener = bind(config.listen, "listen").await?;
        let local_addr = listener.local_addr()?;
        info!(addr = %local_addr, "listening");

        // Streams (SSE, WebSocket, gRPC) never finish on their own, so the
        // servers' graceful shutdown would wait forever unless the engine
        // closes them first; then both servers stop.
        let stop = CancellationToken::new();
        tokio::spawn({
            let (stop, notify) = (stop.clone(), notify.clone());
            async move {
                shutdown.await;
                info!("shutting down; closing streams");
                notify.shutdown().await;
                stop.cancel();
            }
        });
        let shutdown = stop;

        let grpc_server = if config.grpc.enabled && (role.api || role.gateway) {
            let service = notifykit::grpc::service_with_config(
                notify.clone(),
                users,
                publishers,
                GrpcConfig {
                    close_on_token_expiry: config.sse.close_on_token_expiry,
                    publish: role.api,
                    subscribe: role.gateway,
                },
            );
            let listener = bind(config.grpc.listen, "grpc.listen").await?;
            let addr = listener.local_addr()?;
            info!(%addr, "serving gRPC");
            let shutdown = shutdown.clone();
            Some((
                addr,
                tokio::spawn(async move {
                    tonic::transport::Server::builder()
                        // Keeps idle Subscribe streams alive through proxies, and
                        // notices clients that vanished without closing.
                        .http2_keepalive_interval(Some(Duration::from_secs(20)))
                        .http2_keepalive_timeout(Some(Duration::from_secs(10)))
                        .trace_fn(|request| {
                            let span = tracing::info_span!("grpc", path = %request.uri().path());
                            if let Some(traceparent) = request
                                .headers()
                                .get("traceparent")
                                .and_then(|value| value.to_str().ok())
                            {
                                notifykit::trace::continue_from(&span, traceparent);
                            }
                            span
                        })
                        .add_service(service)
                        .serve_with_incoming_shutdown(
                            tokio_stream::wrappers::TcpListenerStream::new(listener),
                            shutdown.cancelled_owned(),
                        )
                        .await
                }),
            ))
        } else {
            None
        };

        let http = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown.cancelled_owned())
                .await
        });
        let (grpc_addr, grpc) = grpc_server.unzip();
        Ok(Self {
            notify,
            local_addr,
            grpc_addr,
            http,
            grpc,
        })
    }

    /// Where the HTTP API listens (useful with port 0).
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Where gRPC listens, if it does on this node.
    pub fn grpc_addr(&self) -> Option<SocketAddr> {
        self.grpc_addr
    }

    /// The engine.
    pub fn notifykit(&self) -> &NotifyKit {
        &self.notify
    }

    /// Waits until the server has stopped after its shutdown signal.
    pub async fn wait(self) -> Result<(), BoxError> {
        self.http.await??;
        if let Some(grpc) = self.grpc {
            grpc.await??;
        }
        Ok(())
    }
}

/// Installs the global Prometheus recorder. Histograms get explicit buckets:
/// without them they would render as summaries, which can't be aggregated
/// across nodes.
fn install_metrics() -> Result<PrometheusHandle, BoxError> {
    let handle = PrometheusBuilder::new()
        .set_buckets_for_metric(
            Matcher::Suffix("_seconds".into()),
            notifykit::metrics::LATENCY_BUCKETS,
        )?
        .install_recorder()?;
    notifykit::describe_metrics();
    metrics::describe_gauge!(
        "notifykit_build_info",
        "Always 1; the version label tells which build is running."
    );
    metrics::gauge!("notifykit_build_info", "version" => env!("CARGO_PKG_VERSION")).set(1.0);

    // The recorder needs periodic upkeep when installed without its own
    // HTTP listener.
    let upkeep = handle.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            upkeep.run_upkeep();
        }
    });
    Ok(handle)
}

/// `GET /metrics` on its own listener.
async fn serve_metrics(
    handle: PrometheusHandle,
    addr: std::net::SocketAddr,
) -> Result<tokio::task::JoinHandle<()>, BoxError> {
    let listener = bind(addr, "metrics.listen").await?;
    info!(addr = %listener.local_addr()?, "serving Prometheus metrics at /metrics");
    let app = Router::new().route(
        "/metrics",
        get(move || {
            let handle = handle.clone();
            async move {
                (
                    [(
                        header::CONTENT_TYPE,
                        "text/plain; version=0.0.4; charset=utf-8",
                    )],
                    handle.render(),
                )
            }
        }),
    );
    Ok(tokio::spawn(async move {
        if let Err(err) = axum::serve(listener, app).await {
            warn!(%err, "metrics listener failed");
        }
    }))
}

/// Logs to stdout, and exports traces over OTLP/HTTP when
/// `tracing.otlp_endpoint` (or the standard `OTEL_EXPORTER_OTLP_ENDPOINT`)
/// is set.
fn init_tracing(
    config: &config::TracingSection,
) -> Result<Option<opentelemetry_sdk::trace::SdkTracerProvider>, BoxError> {
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_otlp::WithExportConfig as _;
    use opentelemetry_sdk::{
        Resource,
        trace::{Sampler, SdkTracerProvider},
    };

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    // Colors only on a terminal: in a container they'd reach the log
    // pipeline as raw escape codes.
    let logs = tracing_subscriber::fmt::layer()
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()));
    let endpoint = config
        .otlp_endpoint
        .clone()
        .or_else(|| std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok());
    let Some(endpoint) = endpoint else {
        tracing_subscriber::registry()
            .with(filter)
            .with(logs)
            .init();
        return Ok(None);
    };

    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(format!("{}/v1/traces", endpoint.trim_end_matches('/')))
        .build()?;
    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        // Follow the caller's sampling decision; sample new traces at the
        // configured ratio.
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
            config.sample_ratio.clamp(0.0, 1.0),
        ))))
        .with_resource(
            Resource::builder()
                .with_service_name(config.service_name.clone())
                .build(),
        )
        .build();
    let traces = tracing_opentelemetry::layer().with_tracer(provider.tracer("notifykit"));
    tracing_subscriber::registry()
        .with(filter)
        .with(logs)
        .with(traces)
        .init();
    info!(%endpoint, ratio = config.sample_ratio, "exporting traces over OTLP/HTTP");
    Ok(Some(provider))
}

/// Binds `addr`, which the `setting` configuration key chose. A failure
/// names both; its kind (e.g. `AddrInUse`) is the bind's.
async fn bind(addr: SocketAddr, setting: &str) -> std::io::Result<tokio::net::TcpListener> {
    tokio::net::TcpListener::bind(addr).await.map_err(|err| {
        std::io::Error::new(
            err.kind(),
            format!("cannot listen on {addr} ({setting}): {err}"),
        )
    })
}

async fn health(State(notify): State<NotifyKit>) -> StatusCode {
    if notify.is_running() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            warn!(%err, "failed to listen for Ctrl+C");
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(err) => {
                warn!(%err, "failed to listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_failed_bind_names_the_address_and_its_setting() {
        let taken = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = taken.local_addr().unwrap();
        let err = bind(addr, "grpc.listen").await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
        let text = err.to_string();
        assert!(
            text.starts_with(&format!("cannot listen on {addr} (grpc.listen): ")),
            "{text}"
        );
    }

    /// A container's soft limit (1,024) is raised to the hard limit.
    #[cfg(unix)]
    #[test]
    fn the_open_file_limit_is_raised() {
        use rlimit::Resource;
        let (_, hard) = Resource::NOFILE.get().unwrap();
        let low = 256.min(hard);
        Resource::NOFILE.set(low, hard).unwrap();
        raise_open_file_limit();
        let (soft, _) = Resource::NOFILE.get().unwrap();
        assert!(soft > low || low == hard, "soft limit stayed at {soft}");
    }
}
